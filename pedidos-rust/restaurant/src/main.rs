use common::{
    messages::{SendMessageToActor, ReceivedMessage},
    pedidos_rust_messages::{PedidosRustMessage, NewCustomer},
    tcp_connections::TcpConnections
};
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};

struct Restaurant {
    id : usize,
    connections: Option<Addr<TcpConnections>>,
}

impl Restaurant {
    fn new(id: usize) -> Restaurant {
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

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        println!("New customer with id {} en x: {} e y: {}", msg.id, msg.x, msg.y);
    }
}


impl Handler<ReceivedMessage> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        
        match serde_json::from_str::<PedidosRustMessage>(&msg.message) {
            Ok(parsed_msg) => match parsed_msg {
                PedidosRustMessage::NewCustomer(new_customer) => ctx.address().do_send(new_customer),
                _ => println!("Unsupported message type"),
            },

            Err(e) => {
                eprintln!("Error deserializando mensaje: {}", e);
            }
        }
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let connections = TcpConnections::new(self.id.clone(), ctx.address().recipient      ()).start();
        self.connections = Some(connections);
    }
}

#[actix_rt::main]
async fn main() {
    println!("Hello, world!");
    Restaurant::new(1).start();

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
