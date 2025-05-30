use common::{
    messages::{SendMessageToActor, ReceivedMessage},
    tcp_connections::TcpConnections,
    pedidos_rust_messages::{NewCustomer, PedidosRustMessage}
};

use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};

struct Customer {
    id : usize,
    connections: Addr<TcpConnections>,
}

impl Customer {
    fn new(id: usize) -> Addr<Customer> {
        Customer::create(|ctx| {
            let connections = TcpConnections::new(id.clone(), ctx.address().recipient()).start();
            Self {
                id,
                connections,
            }
        })
    }

    fn send_message(&mut self, to_id: usize, msg: PedidosRustMessage) {
        self.connections.do_send(
            SendMessageToActor {
                id: to_id,
                message: msg,
            }
        )
    }
}

impl Actor for Customer {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Context<Self>) {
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
    fn handle(&mut self, msg: ReceivedMessage, _ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            _ => println!("Unexpected message"),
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
    Customer::new(id);

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
