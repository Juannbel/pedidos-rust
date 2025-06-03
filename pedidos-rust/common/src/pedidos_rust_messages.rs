use crate::actor_identifier::ActorIdentifier;
use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewCustomer {
    pub identifier: ActorIdentifier,
    pub x: usize,
    pub y: usize,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct AvailableRestaurants {
    pub restaurants: Vec<ActorIdentifier>,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewRestaurant {
    pub identifier: ActorIdentifier,
    pub x: usize,
    pub y: usize,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RestaurantConnected {
    pub leader_identifier: ActorIdentifier,
    // aca tambien iria info por si se reconectó
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct Disconnection {
    pub disconnected_actor: ActorIdentifier,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", content = "data")]
pub enum PedidosRustMessage {
    NewCustomer(NewCustomer),
    NewRestaurant(NewRestaurant),
    RestaurantConnected(RestaurantConnected),
    AvailableRestaurants(AvailableRestaurants),
    Disconnection(Disconnection),
}
