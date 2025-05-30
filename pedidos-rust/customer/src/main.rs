use common::{
    messages::{SendMessageToActor, ReceivedMessage},
    tcp_connections::TcpConnections,
    pedidos_rust_messages::{NewCustomer, PedidosRustMessage}
};

use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};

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

    fn send_message(&mut self, to_id: usize, msg: PedidosRustMessage) {
        if let Some(connections) = &self.connections {
            connections.do_send(
                SendMessageToActor {
                    id: to_id,
                    message: serde_json::to_string(&msg).expect("PedidosRustMessage is serializable"),
                }
            )
        }
    }
}

impl Actor for Customer {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let connections = TcpConnections::new(self.id.clone(), ctx.address().recipient()).start();
        self.connections = Some(connections);

        let new_customer = NewCustomer {
            id: 1,
            x: 10,
            y: 4,
        };
        self.send_message(1, PedidosRustMessage::NewCustomer(new_customer))
    }
}

impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        if let Ok(message) = serde_json::from_str::<PedidosRustMessage>(msg.message.as_str()) {
            match message {
                _ => println!("Unexpected message"),
            }
        } else {
            println!("Error parsing message");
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
    Customer::new(id).start();

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
