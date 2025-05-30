use common::messages::{TcpConnections, MessageToActor, Start, TcpMessage};
use actix::{Actor, ActorFutureExt, Addr, Context, Handler, Message, StreamHandler, WrapFuture};

struct Customer {
    id : usize,
    connections: Addr<TcpConnections>,
}

impl Customer {
    fn new(id: usize) -> Customer {
        Self {
            id,
            connections : TcpConnections::new(id).start()
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
struct Start {}

impl Handler<Start> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: Start, _ctx: &mut Context<Self>) -> Self::Result {
        self.connections.do_send(MessageToActor {
            id: 1,
            message: "A ver si esto anda\n".to_string(),
        });
    }
}

impl Actor for Customer {
    type Context = Context<Self>;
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
