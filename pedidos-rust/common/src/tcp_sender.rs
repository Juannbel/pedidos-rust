use actix::{Actor, ActorContext, Addr, Context, Handler, Recipient, StreamHandler};
use actix_async_handler::async_handler;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::net::TcpStream;
use crate::messages::{TcpMessage, ReceivedMessage, Disconnection};
use crate::pedidos_rust_messages::PedidosRustMessage;
use crate::tcp_connections::TcpConnections;

pub struct TcpSender {
    // Addr of the connections manager
    connections_addr : Addr<TcpConnections>,
    // Addr of the principal actor of the app
    actor_addr: Recipient<ReceivedMessage>,
    write: Option<WriteHalf<TcpStream>>,
    other_actor_id: usize,
}

impl TcpSender {
    pub fn new(connections_addr : Addr<TcpConnections>, actor_addr: Recipient<ReceivedMessage>, write: Option<WriteHalf<TcpStream>>, other_actor_id : usize) -> TcpSender {
        TcpSender {
            connections_addr,
            actor_addr,
            write,
            other_actor_id
        }
    }
}

impl Actor for TcpSender {
    type Context = Context<Self>;
}


impl StreamHandler<Result<String, std::io::Error>> for TcpSender {
    fn handle(&mut self, msg: Result<String, std::io::Error>, _ctx: &mut Self::Context) {
        if let Ok(string_msg) = msg {
            if let Ok(pedidos_rust_message) = serde_json::from_str::<PedidosRustMessage>(&string_msg) {
                self.actor_addr.do_send(ReceivedMessage {
                    message: pedidos_rust_message
                });
            } else {
                println!("ERROR deserializing PedidosRustMessage");
            }
        } else {
            println!("ERROR")
        }
    }

    fn finished(&mut self, ctx: &mut Self::Context) {
        println!("Actor of id: {} gone", self.other_actor_id);
        self.connections_addr.do_send(Disconnection {
           id: self.other_actor_id,
        });
        ctx.stop();
    }
}

#[async_handler]
impl Handler<TcpMessage> for TcpSender {
    type Result = ();

    async fn handle(&mut self, msg: TcpMessage, _ctx: &mut Self::Context) -> Self::Result {
        let mut write = self.write.take()
            .expect("No debería poder llegar otro mensaje antes de que vuelva por usar AtomicResponse");

        let ret_write = async move {
            println!("VOY A ESCRIBIR");
            write.write_all(format!("{}\n", msg.message).as_bytes()).await.expect("Should have sent");
            println!("ESCRIBI");
            write
        }.await;

        self.write = Some(ret_write);
    }
}
