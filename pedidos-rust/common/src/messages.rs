use actix::{Actor, Addr, AsyncContext, Context, Handler, Message, StreamHandler};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf, ReadHalf, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream};
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct Start {}

#[derive(Message)]
#[rtype(result = "()")]
pub(crate) struct Connection {
    pub(crate) id: usize,
    pub(crate) tcp_stream: TcpStream,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub(crate) struct TcpMessage {
    pub(crate) message: String,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct MessageToActor {
    pub id: usize,
    pub message: String,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct NewCustomer {
    pub id: usize,
    pub x: usize,
    pub y: usize
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "data")]
pub enum RestaurantMessage {
    NewCustomer(NewCustomer)
}

