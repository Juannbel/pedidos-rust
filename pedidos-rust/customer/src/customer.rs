use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::Config;
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{AvailableRestaurants, NewCustomer, PedidosRustMessage};
use common::tcp_connections::TcpConnections;

pub(crate) struct Customer {
    identifier: ActorIdentifier,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    x: usize,
    y: usize,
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
                x: actor_info.x,
                y: actor_info.y,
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
            x: self.x,
            y: self.y,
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
        println!("Ah mira vos, podría pedir en cualquiera de estos restaurantes:");
        for restaurant_identifier in msg.restaurants {
            println!("- {}", restaurant_identifier);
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
            _ => println!("Unexpected message"),
        }
    }
}
