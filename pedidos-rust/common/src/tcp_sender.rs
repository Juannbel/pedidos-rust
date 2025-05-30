use actix::{Actor, Context, Handler, StreamHandler};
use actix_async_handler::async_handler;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::net::TcpStream;
use crate::TcpMessage;

pub struct TcpSender {
    write: Option<WriteHalf<TcpStream>>,
}

impl TcpSender {
    pub fn new(write: Option<WriteHalf<TcpStream>>) -> TcpSender {
        TcpSender { write }
    }
}

impl Actor for TcpSender {
    type Context = Context<Self>;
}

impl StreamHandler<Result<String, std::io::Error>> for TcpSender {
    fn handle(&mut self, msg: Result<String, std::io::Error>, _ctx: &mut Self::Context) {
        if let Ok(msg) = msg {
            println!("{}", msg)
        } else {
            println!("ERROR")
        }
    }
}

#[async_handler]
impl Handler<TcpMessage> for TcpSender {
    type Result = ();

    async fn handle(&mut self, msg: TcpMessage, ctx: &mut Self::Context) -> Self::Result {
        let mut write = self.write.take()
            .expect("No debería poder llegar otro mensaje antes de que vuelva por usar AtomicResponse");

        let ret_write = async move {
            write.write_all(msg.message.as_bytes()).await.expect("Should have sent");
            write
        }.await;

        self.write = Some(ret_write);
    }
}
