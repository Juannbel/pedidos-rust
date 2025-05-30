use common::{MessageToActor, TcpConnections, Start};
use actix::{Actor, ActorFutureExt, Addr, Context, Handler, Message, StreamHandler, WrapFuture};

struct Restaurant {
    id : usize,
    connections: Addr<TcpConnections>,
}

impl Restaurant {
    fn new(id: usize) -> Restaurant {
        Self {
            id,
            connections : TcpConnections::new(id).start()
        }
    }
}


impl Handler<Start> for Restaurant {
    type Result = ();
    fn handle(&mut self, _msg: Start, _ctx: &mut Context<Self>) -> Self::Result {
        self.connections.do_send(Start {});
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;
}

#[actix_rt::main]
async fn main() {
    println!("Hello, world!");
    Restaurant::new(1).start().do_send(Start {});
    tokio::signal::ctrl_c().await.expect("failed to listen for event");

}
