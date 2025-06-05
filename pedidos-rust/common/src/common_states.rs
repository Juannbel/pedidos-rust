use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::{config::Position, pedidos_rust_messages::Order};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum RiderState {
    Free(Position),
    /// If a rider is in this state, they are waiting for confirmation of a job and do not accept other offers.
    WaitingConfirmation(Order),
    GoingToPickUpOrder(Order),
    DeliveringOrderToDiner(Order),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum OrderState {
    PendingOrder,
    PreparingOrder,
    ReadyOrder,
    PickedUpOrder,
    Deleted,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RestaurantOrdersInfo {
    // All hashmaps use the diner ID as the key (the person who placed the order)
    // Orders pending payment authorization
    pub unconfirmed_orders: HashMap<usize, Order>,

    // Orders currently being prepared
    pub orders_in_preparation: HashMap<usize, Order>,

    // Orders ready and waiting for a courier (ready at the restaurant)
    pub orders_ready_for_pickup: HashMap<usize, Order>,

    // Orders that have been picked up by the courier (info is inside the order)
    pub picked_up_orders: HashMap<usize, Order>,
}
