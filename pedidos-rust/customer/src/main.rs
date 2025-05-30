use common::{
    messages::{MessageToActor, Start, RestaurantMessage},
    tcp_connections::TcpConnections
};

use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use common::messages::NewCustomer;
use serde::{Deserialize, Serialize};

struct Customer {
    id : usize,
    connections: Option<Addr<TcpConnections>>,
}

impl Customer {
    fn new(id: usize) -> Customer {
        Self {
            id,
            connections : None
        }
    }
}

impl Handler<Start> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: Start, ctx: &mut Context<Self>) -> Self::Result {
        let new_customer = NewCustomer {
            id: self.id,
            x: 10,
            y: 4,
        };
        let new_customer = RestaurantMessage::NewCustomer(NewCustomer {
            id: 1,
            x: 10,
            y: 4,
        });
        let connections = TcpConnections::new(self.id.clone(), ctx.address().recipient()).start();
        connections.do_send(Start {});

        connections.do_send(
            MessageToActor {
                id: 1,
                message: serde_json::to_string(&new_customer).unwrap(),
            }
        );

        self.connections = Some(connections);

    }
}

impl Actor for Customer {
    type Context = Context<Self>;
}

#[derive(Serialize, Deserialize, Debug)]
enum CustomerMessage {

}

impl Handler<MessageToActor> for Customer {
    type Result = ();
    fn handle(&mut self, msg: MessageToActor, ctx: &mut Context<Self>) -> Self::Result {
        println!("PARSING MESSAGE");
        // matchear a ver que mensaje es
        if let Ok(message) = serde_json::from_str::<CustomerMessage>(msg.message.as_str()) {
            match message {
            }
        }
    }
}

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();

    let id = if args.len() > 1 {
        args[1].parse::<usize>().expect("El ID debe ser un número")
    } else {
        eprintln!("Uso: cargo run -- <id>");
        std::process::exit(1);
    };

    println!("Hello, world. Starting customer");
    Customer::new(id).start().do_send(Start {});

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
