use actix::{Actor, Context, Handler, Recipient, StreamHandler};
use actix_async_handler::async_handler;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::net::TcpStream;
use crate::messages::{TcpMessage, ReceivedMessage};
use crate::pedidos_rust_messages::PedidosRustMessage;

pub struct TcpSender {
    actor_addr: Recipient<ReceivedMessage>,
    write: Option<WriteHalf<TcpStream>>,
    other_actor_id: usize,
}

impl TcpSender {
    pub fn new(actor_addr: Recipient<ReceivedMessage>, write: Option<WriteHalf<TcpStream>>, other_actor_id : usize) -> TcpSender {
        TcpSender {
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
}

#[async_handler]
impl Handler<TcpMessage> for TcpSender {
    type Result = ();

    async fn handle(&mut self, msg: TcpMessage, _ctx: &mut Self::Context) -> Self::Result {
        let mut write = self.write.take()
            .expect("No debería poder llegar otro mensaje antes de que vuelva por usar AtomicResponse");

        let ret_write = async move {
            write.write_all(format!("{}\n", msg.message).as_bytes()).await.expect("Should have sent");
            write
        }.await;

        self.write = Some(ret_write);
    }
}
