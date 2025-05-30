use common::{
    messages::{MessageToActor, Start, RestaurantMessage},
    tcp_connections::TcpConnections
};
use serde::{Deserialize, Serialize};
use actix::{Actor, ActorFutureExt, Addr, AsyncContext, Context, Handler, Message, StreamHandler, WrapFuture};
use serde_json::Serializer;
use common::messages::NewCustomer;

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
}


impl Handler<Start> for Restaurant {
    type Result = ();
    fn handle(&mut self, _msg: Start, ctx: &mut Context<Self>) -> Self::Result {
        let connections = TcpConnections::new(self.id.clone(), ctx.address().recipient      ()).start();
        connections.do_send(Start {});
        self.connections = Some(connections);
    }
}

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, ctx: &mut Context<Self>) -> Self::Result {
        println!("New customer with id {} en x: {} e y: {}", msg.id, msg.x, msg.y);
    }
}


impl Handler<MessageToActor> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: MessageToActor, ctx: &mut Context<Self>) -> Self::Result {
        println!("HOLA {}", &msg.message);
        // matchear a ver que mensaje es
        //if let Ok(message) = serde_json::from_str::<RestaurantMessage>(msg.message.as_str()) {
        //    match message {
        //        RestaurantMessage::NewCustomer(resolved) => {
        //            ctx.address().do_send(resolved);
        //        }
        //    }
        //} else {
        //    println!("Cannot parse {:?}", msg.message);
        //}
        
        match serde_json::from_str::<RestaurantMessage>(&msg.message) {
            Ok(parsed_msg) => match parsed_msg {
                RestaurantMessage::NewCustomer(data) => {
                    // reenviar mensaje al actor superior
                    ctx.address().do_send(data);
                }
                // y así con los demás
            },
            Err(e) => {
                eprintln!("Error deserializando mensaje: {}", e);
            }
        }
    }
}

impl Restaurant {
    fn send_message(&mut self, to_id: usize, msg: String) {
        if let Some(connections) = &self.connections {
            connections.do_send(
                MessageToActor {
                    id: to_id,
                    message: msg
                }
            )
        }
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
