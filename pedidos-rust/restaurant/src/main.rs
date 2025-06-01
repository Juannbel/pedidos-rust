use common::{
    messages::{SendMessageToActor, ReceivedMessage},
    pedidos_rust_messages::{PedidosRustMessage, NewCustomer},
    tcp_connections::TcpConnections
};
use actix::{Actor, ActorContext, Addr, AsyncContext, Context, Handler, Message};
use actix_rt::System;
use common::pedidos_rust_messages::NoRestaurantsAvailables;

struct Restaurant {
    id : usize,
    first_restaurant_id: Option<usize>,
    connections: Addr<TcpConnections>,
}

impl Restaurant {
    async fn new(id: usize) -> Result<Addr<Restaurant>, String> {
        match TcpConnections::new(id.clone()).await {
            Err(_) => { Err("Id already in use".to_string()) },
            Ok(mut connections) => {
                let first_restaurant_id = connections.connect_to_restaurant().await;
                let my_addr = Restaurant::create(move |ctx| {
                    connections.set_actor_addr(ctx.address().recipient());
                    Self {
                        id,
                        first_restaurant_id,
                        connections: connections.start(),
                    }
                });
                Ok(my_addr)
            }
        }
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
        if self.first_restaurant_id.is_none() {
            println!("No first_restaurant id detected. Should be leader");
        } else {
            println!("First restaurant id: {}", self.first_restaurant_id.unwrap());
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

    if let Err(e) = Restaurant::new(id).await {
        println!("Error: {}", e);
        return;
    }

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
