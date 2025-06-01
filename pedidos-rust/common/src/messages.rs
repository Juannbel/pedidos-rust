use actix::{Handler, Message};
use tokio::net::{TcpStream};
use serde::{Deserialize, Serialize};
use crate::pedidos_rust_messages::PedidosRustMessage;

#[derive(Message)]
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
pub struct SendMessageToActor {
    pub id: usize,
    pub message: PedidosRustMessage,
    pub try_next: bool,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct ReceivedMessage {
    pub message: PedidosRustMessage,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Disconnection {
    pub id : usize,
}
