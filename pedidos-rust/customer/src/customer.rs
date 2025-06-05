use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::{Config, Position};
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    AvailableRestaurants, CustomerConnected, Disconnection, NewCustomer, Order, OrderCancelled, PedidosRustMessage
};
use common::common_states::OrderState;
use common::tcp_connections::TcpConnections;
use std::time::Duration;

pub(crate) struct Customer {
    identifier: ActorIdentifier,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    position: Position,
    leader: Option<ActorIdentifier>,
    order: Option<Order>,
    order_state: Option<OrderState>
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
                leader : None,
                order: None,
                order_state: None,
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
        println!("Ah mira vos, el lider es {}, podría pedir en cualquiera de estos restaurantes:", msg.leader);
        self.leader = Some(msg.leader);
        for restaurant_identifier in &msg.restaurants {
            println!("- {}", restaurant_identifier);
        }

        // elegir alguno (capaz despues puede ser un input)
        let selected_restaurant = msg.restaurants[0].clone();
        let order = Order {
            restaurant_identifier: selected_restaurant,
            customer_identifier: self.identifier,
            customer_position: self.position,
            total_amount: 500,
            restaurant_position: Position(0, 0),
            assigned_rider: None,
        };

        self.order = Some(order.clone());
        self.order_state = Some(OrderState::PendingOrder);

        self.send_message(selected_restaurant, PedidosRustMessage::Order(order));
        // enviar autorizacion de pago al gateway

        ctx.run_later(Duration::from_secs(2), |customer, _| {
            if customer.order_state == Some(OrderState::PendingOrder) {
            //if matches!(customer.order_state, Some(OrderState::PendingOrder)) {
                println!("No me confirmaron por si o por no");
                std::process::exit(0);
            }
        });

    }
}

impl Handler<CustomerConnected> for Customer {
    type Result = ();
    fn handle(&mut self, msg: CustomerConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("I already had a pending order: {:?}", msg.order);
        self.order = Some(msg.order);
        self.leader == Some(msg.leader);
    }
}

//impl Handler<Disconnection> for Customer {
//    type Result = ();
//    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
//        println!("{} se desconectó", msg.disconnected_actor);
//        if self.leader = Some(msg.disconnected_actor) {
//            println!("Justo era el lider, espero que me avisen cuando haya un nuevo coordinator");
//            self.leader = None;
//        }
//    }
//}
//
//impl Handler<OrderInPreparation> for Customer {
//    type Result = ();
//    fn handle(&mut self, msg: OrderInPreparation, _ctx: &mut Context<Self>) -> Self::Result {
//        println!("recibí una orden: {}", msg.order);
//    }
//}
//
//impl Handler<OrderReady> for Customer {
//    type Result = ();
//    fn handle(&mut self, msg: OrderReady, _ctx: &mut Context<Self>) -> Self::Result {
//        println!("Me avisan que esta la orden ready");
//        self.order_state = Some(OrderState::ReadyOrder);
//        ()
//    }
//
//
//
//}
//
//impl Handler<OrderCancelled> for Customer {
//    type Result = ();
//    fn handle(&mut self, msg: OrderCancelled, _ctx: &mut Context<Self>) -> Self::Result {
//        println!("Se cancelo la orden: {}", msg.reason)
//    }
//}


impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::AvailableRestaurants(available_restaurants) => {
                ctx.address().do_send(available_restaurants)
            },
            PedidosRustMessage::CustomerConnected(customer_conected) => {
                ctx.address().do_send(customer_conected)
            },
            //PedidosRustMessage::Disconnection(disconnection) => {
            //    ctx.address().do_send(disconnection);
            //},
            //PedidosRustMessage::OrderInPreparation(order_in_prep) => {
            //    ctx.address().do_send(order_in_prep);
            //},
            //PedidosRustMessage::OrderReady(order_ready) => {
            //    ctx.address().do_send(order_ready);
            //},
            //PedidosRustMessage::OrderCancelled(order_cancelled) => {
            //    ctx.address().do_send(order_cancelled);
            //},

            _ => println!("Unexpected message"),
        }
    }
}
