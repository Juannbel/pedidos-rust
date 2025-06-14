use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Display;

use crate::actor_identifier::ActorIdentifier;
use crate::pedidos_rust_messages::Order;
use serde_with::{DisplayFromStr, serde_as};

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum RiderState {
    Free,
    /// If a rider is in this state, they are waiting for confirmation of a job and do not accept other offers.
    WaitingConfirmation(Order),
    GoingToPickUpOrder(Order),
    DeliveringOrderToDiner(Order),
}

impl Display for RiderState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match self {
            RiderState::Free => "free",
            RiderState::WaitingConfirmation(_) => "waiting confirmation",
            RiderState::GoingToPickUpOrder(_) => "going to pick up order",
            RiderState::DeliveringOrderToDiner(_) => "delivering order",
        };

        write!(f, "{}", state)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum OrderState {
    PendingPayment,
    PendingOrderConfirmation,
    PreparingOrder,
    ReadyOrder,
    PickedUpOrder,
    Canceled,
    Deleted,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CancellationReason {
    WaitedTooLong,
    PaymentDeclined,
    NoRiderAvailable,
    OutOfStock,
    RestaurantUnavailable,
    RiderUnavailable,
    Other(String),
}

#[serde_as]
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RestaurantOrdersInfo {
    // Orders currently being prepared
    #[serde_as(as = "HashMap<DisplayFromStr, _>")]
    pub orders_in_preparation: HashMap<ActorIdentifier, Order>,

    // Orders ready and waiting for a courier (ready at the restaurant)
    #[serde_as(as = "HashMap<DisplayFromStr, _>")]
    pub orders_ready_for_pickup: HashMap<ActorIdentifier, Order>,

    // Orders that have been picked up by the courier (info is inside the order)
    #[serde_as(as = "HashMap<DisplayFromStr, _>")]
    pub picked_up_orders: HashMap<ActorIdentifier, Order>,
}
