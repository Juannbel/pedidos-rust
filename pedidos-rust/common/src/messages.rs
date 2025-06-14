use crate::actor_identifier::ActorIdentifier;
use crate::pedidos_rust_messages::PedidosRustMessage;
use actix::Message;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;

#[derive(Message)]
#[rtype(result = "()")]
pub struct Start {}

#[derive(Message)]
#[rtype(result = "()")]
pub(crate) struct Connection {
    pub(crate) actor_identifier: ActorIdentifier,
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
    pub actor_identifier: ActorIdentifier,
    pub message: PedidosRustMessage,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct SendMessageToGreaterRestaurants {
    pub message: PedidosRustMessage,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct Broadcast {
    pub message: PedidosRustMessage,
}

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct ReceivedMessage {
    pub message: PedidosRustMessage,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Disconnection {
    pub actor_identifier: ActorIdentifier,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Stop {}