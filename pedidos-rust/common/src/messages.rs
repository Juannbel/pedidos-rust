use actix::{Actor, Addr, AsyncContext, Context, Handler, Message, StreamHandler};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf, ReadHalf, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Message)]
#[rtype(result = "()")]
pub struct Start {}

#[derive(Message)]
#[rtype(result = "()")]
struct Connection {
    id : usize,
    tcp_stream: TcpStream,
    // tcp_sender : Addr<TcpSender,
}

#[derive(Message)]
#[rtype(result = "()")]
struct TcpMessage {
    message : String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct MessageToActor {
    pub id : usize,
    pub message : String,
}




