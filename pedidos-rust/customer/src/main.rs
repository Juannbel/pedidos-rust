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
                try_next: false
            }
        )
    }
}

impl Actor for Customer {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        ctx.address().do_send(Start {});
    }

}

#[async_handler]
impl Handler<Start> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: Start, ctx: &mut Self::Context) -> Self::Result {

        let new_customer = NewCustomer {
            id: 1,
            x: 10,
            y: 4,
        };

        self.connections.do_send(SendMessageToActor {
            id: 0,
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
    Customer::new(id);

    tokio::signal::ctrl_c().await.expect("failed to listen for event");
}
