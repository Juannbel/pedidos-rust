use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewCustomer {
    pub id: usize,
    pub x: usize,
    pub y: usize
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NoRestaurantsAvailables {}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", content = "data")]
pub enum PedidosRustMessage {
    NewCustomer(NewCustomer),
    NoRestaurantsAvailables(NoRestaurantsAvailables),
}
