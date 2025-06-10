use std::collections::HashMap;
use std::fmt::Display;
use serde::{Deserialize, Serialize};

use crate::actor_identifier::{ActorIdentifier, ActorType};
use crate::{config::Position, pedidos_rust_messages::Order};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum RiderState {
    Free(Position),
    /// If a rider is in this state, they are waiting for confirmation of a job and do not accept other offers.
    WaitingConfirmation(Order),
    GoingToPickUpOrder(Order),
    DeliveringOrderToDiner(Order),
}

impl Display for RiderState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match self {
            RiderState::Free(_) => "free",
            RiderState::WaitingConfirmation(_) => "waiting confirmation",
            RiderState::GoingToPickUpOrder(_) => "going to pick up order",
            RiderState::DeliveringOrderToDiner(_) => "delivering order",
        };

        write!(f, "{}", state)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum OrderState {
    PendingOrder,
    PreparingOrder,
    ReadyOrder,
    PickedUpOrder,
    Canceled,
    Deleted,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CancellationReason {
    PaymentDeclined,
    NoRiderAvailable,
    OutOfStock,
    RestaurantUnavailable,
    RiderUnavailable,
    Other(String),
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RestaurantOrdersInfo {
    // All hashmaps use the diner ID as the key (the person who placed the order)
    // Orders pending payment authorization
    pub unconfirmed_orders: HashMap<ActorIdentifier, Order>,

    // Orders currently being prepared
    pub orders_in_preparation: HashMap<ActorIdentifier, Order>,

    // Orders ready and waiting for a courier (ready at the restaurant)
    pub orders_ready_for_pickup: HashMap<ActorIdentifier, Order>,

    // Orders that have been picked up by the courier (info is inside the order)
    pub picked_up_orders: HashMap<ActorIdentifier, Order>,
}
