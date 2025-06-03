use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::Config;
use common::{
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{NewCustomer, NewRestaurant, PedidosRustMessage, RestaurantConnected},
    tcp_connections::TcpConnections,
};

struct Restaurant {
    actor_identifier: ActorIdentifier,
    first_restaurant_identifier: Option<ActorIdentifier>,
    connections: Addr<TcpConnections>,
    leader_identifier: Option<ActorIdentifier>,
}

impl Restaurant {
    async fn new(id: usize, config: Config) -> Result<Addr<Restaurant>, String> {
        let actor_identifier = ActorIdentifier::new(id, ActorType::Restaurant);
        let mut connections = TcpConnections::new(actor_identifier, config).await?;

        let first_restaurant_identifier = connections.connect_to_restaurant().await;
        let my_addr = Restaurant::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                actor_identifier,
                first_restaurant_identifier,
                connections: connections.start(),
                leader_identifier: None,
            }
        });

        Ok(my_addr)
    }

    fn send_message(&mut self, to_identifier: ActorIdentifier, msg: PedidosRustMessage) {
        self.connections.do_send(SendMessageToActor {
            actor_identifier: to_identifier,
            message: msg,
        })
    }
}

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_id) = self.leader_identifier {
            if leader_id == self.actor_identifier {
                println!("New {} en x: {} e y: {}", msg.identifier, msg.x, msg.y);
            } else {
                self.send_message(leader_id, PedidosRustMessage::NewCustomer(msg));
            }
        }
    }
}

impl Handler<NewRestaurant> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewRestaurant, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_identifier) = self.leader_identifier {
            if leader_identifier == self.actor_identifier {
                println!("New {} en x: {} e y: {}", msg.identifier, msg.x, msg.y);
                let connected = RestaurantConnected { leader_identifier };
                self.send_message(
                    msg.identifier,
                    PedidosRustMessage::RestaurantConnected(connected),
                );
            } else {
                self.send_message(leader_identifier, PedidosRustMessage::NewRestaurant(msg));
            }
        } else {
            // probablemente haya que guardarse el mensaje de alguna forma
            // y cuando sepamos quien es el lider lo reenviamos
            println!("No leader yet");
        }
    }
}

impl Handler<RestaurantConnected> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RestaurantConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Now I know who the leader is: {}", msg.leader_identifier);
        self.leader_identifier = Some(msg.leader_identifier);
        // podria ver si tenia mensajes para enviar al lider y enviarlos
    }
}

impl Handler<ReceivedMessage> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::NewCustomer(new_customer) => ctx.address().do_send(new_customer),
            PedidosRustMessage::NewRestaurant(new_restaurant) => {
                ctx.address().do_send(new_restaurant)
            }
            PedidosRustMessage::RestaurantConnected(restaurant_connected) => {
                ctx.address().do_send(restaurant_connected)
            } //_ => println!("Unsupported message type"),
        }
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        if let Some(first_restaurant_identifier) = self.first_restaurant_identifier {
            let new_restaurant = NewRestaurant {
                identifier: self.actor_identifier,
                x: 10,
                y: 5,
            };

            println!("Sending my info to first restaurant I connected to");
            self.send_message(
                first_restaurant_identifier,
                PedidosRustMessage::NewRestaurant(new_restaurant),
            );
        } else {
            println!("No first_restaurant id detected. Should be leader");
            self.leader_identifier = Some(self.actor_identifier);
        }
    }
}

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();

    let id = if args.len() > 2 {
        args[1].parse::<usize>().expect("El ID debe ser un número")
    } else {
        eprintln!("Uso: cargo run -- <id>");
        std::process::exit(1);
    };

    let config_path = args[2].parse::<String>().expect("El ID debe ser un número");

    let config = Config::load_from(config_path).expect("");

    println!("Hello, world. Starting restaurant");
    if let Err(e) = Restaurant::new(id, config).await {
        println!("Error: {}", e);
        return;
    }

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
