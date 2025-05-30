use actix::{Actor, Addr, AsyncContext, Context, Handler, Message, StreamHandler};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf, ReadHalf, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream};
use serde::{Deserialize, Serialize};
use crate::pedidos_rust_messages::PedidosRustMessage;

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
pub struct SendMessageToActor {
    pub id: usize,
    pub message: PedidosRustMessage,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct ReceivedMessage {
    pub message: PedidosRustMessage,
}
