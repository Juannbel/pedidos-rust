use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::common_states::OrderState;
use common::config::{Config, Position};
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    AvailableRestaurants, CancelOrder, CancellationReason, Coordinator, CustomerConnected,
    Disconnection, NewCustomer, Order, OrderCancelled, OrderDelivered, OrderInPreparation,
    OrderReady, PaymentAuthorization, PaymentAuthorizationResponse, PaymentRefunded,
    PedidosRustMessage,
};
use common::tcp_connections::TcpConnections;
use rand::Rng;
use std::time::Duration;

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
    fn handle(&mut self, msg: AvailableRestaurants, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Ah mira vos, el lider es {}, podría pedir en cualquiera de estos restaurantes:",
            msg.leader
        );
        self.leader = Some(msg.leader);
        if msg.restaurants.is_empty() {
            println!(
                "No hay restaurantes para pedir, se ve que estoy lejos de todo, la peor, ojala lleguen a mi ciudad"
            );
            std::process::exit(0);
        }

        for (restaurant_identifier, position) in &msg.restaurants {
            println!("- {} que queda en {:?}", restaurant_identifier, position);
        }

        let mut rng = rand::rng();
        let index = rng.random_range(0..msg.restaurants.len());
        let selected_restaurant = &msg.restaurants[index];
        let amount: usize = rng.random_range(5000..50000);
        println!(
            "Me convenció el {}. Pido por {} pesos crocantes",
            selected_restaurant.0, amount
        );
        let order = Order {
            restaurant_identifier: selected_restaurant.0,
            customer_identifier: self.identifier,
            customer_position: self.position,
            total_amount: amount,
            restaurant_position: selected_restaurant.1,
            assigned_rider: None,
            state: OrderState::PendingOrder,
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
    fn handle(&mut self, msg: CustomerConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("I already had a pending order: {:?}", msg.order);
        self.order = Some(msg.order);
        self.leader = Some(msg.leader);
    }
}

impl Handler<Disconnection> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        println!("{} se desconectó", msg.disconnected_actor);
        if self.leader == Some(msg.disconnected_actor) {
            println!("Justo era el lider, espero que me avisen cuando haya un nuevo coordinator");
            self.leader = None;
        }
    }
}

impl Handler<OrderInPreparation> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderInPreparation, ctx: &mut Context<Self>) -> Self::Result {
        println!("Me avisan que ya estan preparando mi orden");
        if let Some(order) = &mut self.order {
            order.state = OrderState::PreparingOrder;
        }

        ctx.run_later(Duration::from_secs(20), |customer, _| {
            if let Some(order) = &customer.order {
                if order.state == OrderState::PreparingOrder {
                    println!("Ya esperé mucho y no me prepararon la orden, le aviso al restaurante al lider y espero mi refund");
                    let cancel = CancelOrder {
                        order: order.clone(),
                        reason: CancellationReason::RestaurantUnavailable
                    };

                    customer.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
                }
            }
        });
    }
}

impl Handler<OrderReady> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderReady, ctx: &mut Context<Self>) -> Self::Result {
        println!("Me avisan que esta la orden ready");
        if let Some(order) = &mut self.order {
            order.state = OrderState::ReadyOrder
        }

        ctx.run_later(Duration::from_secs(20), |customer, _| {
            if let Some(order) = &customer.order {
                if order.state == OrderState::ReadyOrder {
                    println!("Parece que no encuentran repartidor pero no me cancelaron la orden, le aviso al lider que cancele y espero un refund");
                    let cancel = CancelOrder {
                        order: order.clone(),
                        reason: CancellationReason::Other("Waited too long".to_string()),
                    };

                    customer.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
                }
            }
        });
    }
}

impl Handler<OrderCancelled> for Customer {
    type Result = ();
    fn handle(&mut self, msg: OrderCancelled, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Se cancelo la orden porque: {:?}", msg.reason);
        // TODO VER PROBLEMA DE PAGO NO REQUIERE REFUND
        println!("Voy a esperar el refund si no es por un problema de pago");
        if let Some(order) = &mut self.order {
            order.state = OrderState::Canceled;
        }
    }
}

impl Handler<Coordinator> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        println!("{} es el nuevo lider", msg.new_leader);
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
        println!("Recibí un refund del gateway, ahora si me voy tranquilo");
        std::process::exit(0);
    }
}

impl Handler<OrderDelivered> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderDelivered, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Recibí el pedido, yumi yumi, ahora si me voy tranquilo");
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
            println!(
                "No me dio la plata para pedir en ese restaurante :(, a fin de mes cobro y vuelvo a pedir"
            );
            std::process::exit(0);
        } else {
            println!(
                "El gateway me dijo que esta bien el pago, ahora si le mando la orden al restaurante"
            );
            let order = self
                .order
                .clone()
                .expect("Setted when sent the authorization");
            self.send_message(
                order.restaurant_identifier,
                PedidosRustMessage::Order(order),
            );
            ctx.run_later(Duration::from_secs(10), |customer, _| {
                let order = customer.order.clone().expect("Setted when sent the authorization");
                if order.state == OrderState::PendingOrder {
                    println!("Ya esperé mucho y no me confirmaron la orden, le aviso al restaurante al lider que quiero cancelar y espero mi refund");
                    let cancel = CancelOrder {
                        order: order.clone(),
                        reason: CancellationReason::RestaurantUnavailable
                    };

                    customer.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
                }
            });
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

            _ => println!("Unexpected message: {:?}", msg.message),
        }
    }
}
