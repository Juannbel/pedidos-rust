use common::{
    messages::{SendMessageToActor, ReceivedMessage},
    pedidos_rust_messages::{PedidosRustMessage, NewCustomer},
    tcp_connections::TcpConnections
};
use actix::{Actor, ActorContext, Addr, AsyncContext, Context, Handler, Message};
use common::pedidos_rust_messages::NoRestaurantsAvailables;

struct Restaurant {
    id : usize,
    connections: Addr<TcpConnections>,
}

impl Restaurant {
    fn new(id: usize) -> Addr<Restaurant> {
        Restaurant::create(|ctx| {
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
                try_next: false
            }
        )
    }
}

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        println!("New customer with id {} en x: {} e y: {}", msg.id, msg.x, msg.y);
    }
}

impl Handler<NoRestaurantsAvailables> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NoRestaurantsAvailables, _ctx: &mut Context<Self>) -> Self::Result {
        println!("No restaurants, i should be the leader");
    }
}


impl Handler<ReceivedMessage> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::NewCustomer(new_customer) => ctx.address().do_send(new_customer),
            PedidosRustMessage::NoRestaurantsAvailables(no_rest) => ctx.address().do_send(no_rest),

            //_ => println!("Unsupported message type"),
        }
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;
    
    fn started(&mut self, ctx: &mut Self::Context) {
        
    }
}

#[actix_rt::main]
async fn main() {
    println!("Hello, world!");
    Restaurant::new(1);

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
