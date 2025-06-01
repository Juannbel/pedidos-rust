use actix::ActorContext;
use std::time::Duration;
use common::{
    messages::{SendMessageToActor, ReceivedMessage, Start},
    tcp_connections::TcpConnections,
    pedidos_rust_messages::{NewCustomer, PedidosRustMessage}
};

use actix::{Actor, Addr, AsyncContext, Context, Handler};
use actix_async_handler::async_handler;
use actix_rt::System;
use common::pedidos_rust_messages::NoRestaurantsAvailables;

struct Customer {
    id : usize,
    first_restaurant_id: usize,
    connections: Addr<TcpConnections>,
}

impl Customer {
    async fn new(id: usize) -> Option<Addr<Customer>> {
        let mut connections = TcpConnections::new(id.clone());

        if let Some(first_restaurant_id) = connections.connect_to_restaurant().await {
            let my_addr = Customer::create(move |ctx| {
                connections.set_actor_addr(ctx.address().recipient());
                Self {
                    id,
                    first_restaurant_id,
                    connections: connections.start(),
                }
            });

            Some(my_addr)

        } else {
            None
        }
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

impl Actor for Customer {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let new_customer = NewCustomer {
            id: 1,
            x: 10,
            y: 4,
        };

        self.connections.do_send(SendMessageToActor {
            id: self.first_restaurant_id,
            message: PedidosRustMessage::NewCustomer(new_customer),
            try_next: true,
        });
    }
}

impl Handler<NoRestaurantsAvailables> for Customer {
    type Result = ();
    fn handle(&mut self, msg: NoRestaurantsAvailables, ctx: &mut Context<Self>) -> Self::Result {
        println!("No restaurants avalible");
    }
}


impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::NoRestaurantsAvailables(no_rest) => ctx.address().do_send(no_rest),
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
    if Customer::new(id).await.is_none() {
        println!("No restaurants available");
        return;
    }


    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
