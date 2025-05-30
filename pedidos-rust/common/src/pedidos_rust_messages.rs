use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct NewCustomer {
    pub id: usize,
    pub x: usize,
    pub y: usize
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "data")]
pub enum PedidosRustMessage {
    NewCustomer(NewCustomer)
}
