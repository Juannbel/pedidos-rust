use common::{
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{NewCustomer, PedidosRustMessage},
    tcp_connections::TcpConnections,
};

use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::Config;

struct Customer {
    identifier: ActorIdentifier,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
}

impl Customer {
    async fn new(id: usize, config: Config) -> Result<Addr<Customer>, String> {
        if !config.customers_info.contains_key(&id) {
            return Err("Invalid id for customer".to_string());
        }

        let identifier = ActorIdentifier::new(id, ActorType::Customer);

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
            x: 10,
            y: 4,
        };

        self.send_message(
            self.first_restaurant_identifier,
            PedidosRustMessage::NewCustomer(new_customer),
        )
        //self.connections.do_send(SendMessageToActor {
        //    id: self.first_restaurant_id,
        //    message: PedidosRustMessage::NewCustomer(new_customer),
        //});
    }
}

impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, _ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            _ => println!("Unexpected message"),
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

    println!("Hello, world. Starting customer");
    if let Err(e) = Customer::new(id, config).await {
        println!("Error: {}", e);
        return;
    }

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for event");
}
