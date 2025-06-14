use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::common_states::OrderState;
use common::config::{Config, Position};
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    AvailableRestaurants, CancelOrder, CancellationReason, Coordinator, CustomerConnected,
    Disconnection, NewCustomer, Order, OrderCancelled, OrderDelivered, OrderInPreparation,
    OrderReady, PaymentAuthorization, PaymentAuthorizationResponse, PaymentRefunded,
    PedidosRustMessage, PickupOrder,
};
use common::tcp_connections::TcpConnections;
use log::{debug, info, warn};
use rand::Rng;
use rand::prelude::ThreadRng;
use std::time::Duration;
use std::{env, io};

pub(crate) struct Customer {
    identifier: ActorIdentifier,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    position: Position,
    leader: Option<ActorIdentifier>,
    order: Option<Order>,
    pending_messages_to_leader: Vec<PedidosRustMessage>,
}

impl Customer {
    const MAX_TIME_TO_WAIT_FOR_UPDATE: Duration = Duration::from_secs(30);
    pub async fn new(id: usize, config: Config) -> Result<Addr<Customer>, String> {
        let identifier = ActorIdentifier::new(id, ActorType::Customer);
        let actor_info = config
            .get_info_for(&identifier)
            .ok_or("Actor info not found in config")?;

        let mut connections = TcpConnections::new(identifier, config)
            .await
            .map_err(|_| "Id already in use".to_string())?;

        let first_restaurant_identifier = connections
            .connect_to_restaurant()
            .await
            .ok_or_else(|| "No restaurants available".to_string())?;

        let my_addr = Customer::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                identifier,
                first_restaurant_identifier,
                connections: connections.start(),
                position: actor_info.position,
                leader: None,
                order: None,
                pending_messages_to_leader: Vec::new(),
            }
        });

        Ok(my_addr)
    }

    fn send_message(&mut self, to_actor: ActorIdentifier, msg: PedidosRustMessage) {
        self.connections.do_send(SendMessageToActor {
            actor_identifier: to_actor,
            message: msg,
        })
    }

    fn send_to_leader(&mut self, msg: PedidosRustMessage) {
        if let Some(leader) = self.leader {
            self.send_message(leader, msg);
        } else {
            self.pending_messages_to_leader.push(msg);
        }
    }

    fn wait_for_update(ctx: &mut Context<Customer>, state: OrderState) {
        ctx.run_later(Self::MAX_TIME_TO_WAIT_FOR_UPDATE, move |customer, _| {
            if let Some(order) = &customer.order {
                if order.state == state {
                    info!("Ya esperé mucho y no hubo ningun avance, le aviso al restaurante al líder que quiero cancelar y espero mi refund");
                    let cancel = CancelOrder {
                        order: order.clone(),
                        reason: CancellationReason::WaitedTooLong
                    };

                    customer.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
                }
            }
        });
    }

    fn restaurant_to_order(
        msg: &AvailableRestaurants,
    ) -> (ThreadRng, &(ActorIdentifier, Position)) {
        info!("Podría pedir en cualquiera de estos restaurantes:",);

        for (i, (restaurant_identifier, position)) in msg.restaurants.iter().enumerate() {
            info!(
                "({}) - {} que queda en {:?}",
                i, restaurant_identifier, position
            );
        }

        let mut rng = rand::rng();

        let ask_for_input = env::var("INPUT").is_ok();
        let mut index: Option<usize> = None;
        if ask_for_input {
            let mut input_string = String::new();
            info!("Seleccione algun restaurante (ingresar indice):");
            io::stdin()
                .read_line(&mut input_string)
                .expect("Error al leer la entrada");

            let chosen: Result<usize, _> = input_string.trim().parse();

            if let Ok(chosen_index) = chosen {
                if chosen_index < msg.restaurants.len() {
                    index = Some(chosen_index);
                }
            }

            if index.is_none() {
                warn!("Opcion invalida, eligiendo aleatoriamente");
            }
        }

        if index.is_none() {
            index = Some(rng.random_range(0..msg.restaurants.len()));
        }

        let selected_restaurant = &msg.restaurants[index.expect("Checked for some")];
        (rng, selected_restaurant)
    }
}

impl Actor for Customer {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Context<Self>) {
        let new_customer = NewCustomer {
            identifier: self.identifier,
            position: self.position,
        };

        self.send_message(
            self.first_restaurant_identifier,
            PedidosRustMessage::NewCustomer(new_customer),
        )
    }
}

impl Handler<AvailableRestaurants> for Customer {
    type Result = ();
    fn handle(&mut self, msg: AvailableRestaurants, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que el líder es {}", msg.leader);

        self.leader = Some(msg.leader);
        if msg.restaurants.is_empty() {
            info!(
                "No hay restaurantes para pedir, se ve que estoy lejos de todo, la peor, ojala lleguen a mi ciudad"
            );
            std::process::exit(0);
        }

        let (mut rng, selected_restaurant) = Self::restaurant_to_order(&msg);

        let amount: usize = rng.random_range(5000..50000);
        info!(
            "Me convenció el {}. Pido por {} pesos",
            selected_restaurant.0, amount
        );
        let order = Order {
            restaurant_identifier: selected_restaurant.0,
            customer_identifier: self.identifier,
            customer_position: self.position,
            total_amount: amount,
            restaurant_position: selected_restaurant.1,
            assigned_rider: None,
            state: OrderState::PendingPayment,
        };

        self.order = Some(order.clone());

        let authorization = PaymentAuthorization {
            customer: self.identifier,
            restaurant: selected_restaurant.0,
            monto: amount,
            datos_tarjeta: "".to_string(),
        };

        self.send_message(
            ActorIdentifier::new(0, ActorType::Gateway),
            PedidosRustMessage::PaymentAuthorization(authorization),
        );
    }
}

impl Handler<CustomerConnected> for Customer {
    type Result = ();
    fn handle(&mut self, msg: CustomerConnected, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "El líder es {} y me avisa que ya tenía una orden puesta en {} por {} pesos",
            msg.leader, msg.order.restaurant_identifier, msg.order.total_amount
        );
        let order_state = msg.order.state.clone();
        self.order = Some(msg.order);
        self.leader = Some(msg.leader);

        Self::wait_for_update(ctx, order_state);
    }
}

impl Handler<Disconnection> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        if self.leader == Some(msg.disconnected_actor) {
            debug!("Se desconectó el líder, espero que me avisen cuando haya uno nuevo");
            self.leader = None;
        }

        if let Some(order) = &self.order {
            if order.state == OrderState::PendingOrderConfirmation
                && order.restaurant_identifier == msg.disconnected_actor
            {
                info!(
                    "Se desconectó el restaurante donde pedí sin confirmarme la orden. Le aviso al líder que cancelo y espero un refund"
                );
                let cancel = CancelOrder {
                    order: order.clone(),
                    reason: CancellationReason::RestaurantUnavailable,
                };

                self.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
            }
        }
    }
}

impl Handler<OrderInPreparation> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderInPreparation, ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que ya están preparando mi orden");
        if let Some(order) = &mut self.order {
            order.state = OrderState::PreparingOrder;
        }

        Self::wait_for_update(ctx, OrderState::PreparingOrder);
    }
}

impl Handler<OrderReady> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderReady, ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que ya esta la orden lista");
        if let Some(order) = &mut self.order {
            order.state = OrderState::ReadyOrder;
            Self::wait_for_update(ctx, OrderState::ReadyOrder);
        }
    }
}

impl Handler<OrderCancelled> for Customer {
    type Result = ();
    fn handle(&mut self, msg: OrderCancelled, _ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Se cancelo la orden porque {:?}. Espero que me hagan el refund",
            msg.reason
        );
        if let Some(order) = &mut self.order {
            order.state = OrderState::Canceled;
        }
    }
}

impl Handler<PickupOrder> for Customer {
    type Result = ();
    fn handle(&mut self, msg: PickupOrder, ctx: &mut Context<Self>) -> Self::Result {
        if let Some(order) = &mut self.order {
            order.state = OrderState::PickedUpOrder;
            order.assigned_rider = msg.order.assigned_rider;
            Self::wait_for_update(ctx, OrderState::PickedUpOrder);
        }
    }
}

impl Handler<Coordinator> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        info!("{} es el nuevo líder", msg.new_leader);
        self.leader = Some(msg.new_leader);
        for message in self.pending_messages_to_leader.clone() {
            self.send_message(msg.new_leader, message);
        }
        self.pending_messages_to_leader.clear();
    }
}

impl Handler<PaymentRefunded> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: PaymentRefunded, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Recibí un refund del gateway, ahora si me voy tranquilo");
        std::process::exit(0);
    }
}

impl Handler<OrderDelivered> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderDelivered, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Recibí el pedido, que rico, aguante PedidosRust");
        std::process::exit(0);
    }
}

impl Handler<PaymentAuthorizationResponse> for Customer {
    type Result = ();
    fn handle(
        &mut self,
        msg: PaymentAuthorizationResponse,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        if !msg.authorized {
            info!(
                "No me dio la plata para pedir en ese restaurante :(, a fin de mes cobro y vuelvo a pedir"
            );
            std::process::exit(0);
        } else {
            info!(
                "El gateway me dijo que esta bien el pago, ahora si le mando la orden al restaurante"
            );

            let order_clone: Order;

            {
                let order = self
                    .order
                    .as_mut()
                    .expect("Set when sent the authorization");
                order.state = OrderState::PendingOrderConfirmation;
                order_clone = order.clone();
            }

            self.send_message(
                order_clone.restaurant_identifier,
                PedidosRustMessage::Order(order_clone),
            );

            Self::wait_for_update(ctx, OrderState::PendingOrderConfirmation);
        }
    }
}

impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::AvailableRestaurants(available_restaurants) => {
                ctx.address().do_send(available_restaurants)
            }
            PedidosRustMessage::CustomerConnected(customer_connected) => {
                ctx.address().do_send(customer_connected)
            }
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection);
            }
            PedidosRustMessage::OrderInPreparation(order_in_prep) => {
                ctx.address().do_send(order_in_prep);
            }
            PedidosRustMessage::OrderReady(order_ready) => {
                ctx.address().do_send(order_ready);
            }
            PedidosRustMessage::PickupOrder(pickup_order) => {
                ctx.address().do_send(pickup_order);
            }
            PedidosRustMessage::OrderCancelled(order_cancelled) => {
                ctx.address().do_send(order_cancelled);
            }
            PedidosRustMessage::OrderDelivered(order_delivered) => {
                ctx.address().do_send(order_delivered);
            }
            PedidosRustMessage::Coordinator(coordinator) => {
                ctx.address().do_send(coordinator);
            }
            PedidosRustMessage::PaymentAuthorizationResponse(authorization_response) => {
                ctx.address().do_send(authorization_response);
            }
            PedidosRustMessage::PaymentRefunded(refunded) => {
                ctx.address().do_send(refunded);
            }

            _ => warn!("Unexpected message: {:?}", msg.message),
        }
    }
}
