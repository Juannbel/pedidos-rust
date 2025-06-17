use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;
use std::fmt::Display;

use crate::actor_identifier::ActorIdentifier;
use crate::pedidos_rust_messages::Order;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum RiderState {
    Free,
    /// Está esperando la confirmación de una orden que le ofrecieron, mientras tanto no acepta otras
    WaitingConfirmation(Order),
    GoingToPickUpOrder(Order),
    DeliveringOrderToCustomer(Order),
}

impl Display for RiderState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match self {
            RiderState::Free => "libre",
            RiderState::WaitingConfirmation(_) => "esperando confirmación",
            RiderState::GoingToPickUpOrder(_) => "yendo a retirar la orden",
            RiderState::DeliveringOrderToCustomer(_) => "yendo a entregar la orden",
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

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct RestaurantOrdersInfo {
    /// Ordenes que estan en preparacion
    #[serde(
        serialize_with = "serialize_actor_map",
        deserialize_with = "deserialize_actor_map"
    )]
    pub orders_in_preparation: HashMap<ActorIdentifier, Order>,

    /// Ordenes que están listas esperando un rider
    #[serde(
        serialize_with = "serialize_actor_map",
        deserialize_with = "deserialize_actor_map"
    )]
    pub orders_ready_for_pickup: HashMap<ActorIdentifier, Order>,

    // Ordenes que recolecto el rider y esta llevando al customer
    #[serde(
        serialize_with = "serialize_actor_map",
        deserialize_with = "deserialize_actor_map"
    )]
    pub picked_up_orders: HashMap<ActorIdentifier, Order>,
}

fn serialize_actor_map<S>(
    map: &HashMap<ActorIdentifier, Order>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let str_map: HashMap<String, &Order> = map.iter().map(|(k, v)| (k.to_string(), v)).collect();
    str_map.serialize(serializer)
}

fn deserialize_actor_map<'de, D>(
    deserializer: D,
) -> Result<HashMap<ActorIdentifier, Order>, D::Error>
where
    D: Deserializer<'de>,
{
    let str_map: HashMap<String, Order> = HashMap::deserialize(deserializer)?;
    let mut map = HashMap::new();
    for (k, v) in str_map {
        let key = k
            .parse::<ActorIdentifier>()
            .map_err(|e| D::Error::custom(format!("Invalid ActorIdentifier: {}", e)))?;
        map.insert(key, v);
    }
    Ok(map)
}
