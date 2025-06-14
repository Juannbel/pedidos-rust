pub use crate::common_states::CancellationReason;
use crate::{
    actor_identifier::ActorIdentifier,
    common_states::{OrderState, RestaurantOrdersInfo, RiderState},
    config::Position,
};
use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewCustomer {
    pub identifier: ActorIdentifier,
    pub position: Position,
}

// If the customer reconnects and has an active order
#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct CustomerConnected {
    pub leader: ActorIdentifier,
    pub order: Order,
}

// If the customer connects and doesn't have an order
#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct AvailableRestaurants {
    pub leader: ActorIdentifier,
    pub restaurants: Vec<(ActorIdentifier, Position)>,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewRestaurant {
    pub identifier: ActorIdentifier,
    pub restaurant_position: Position,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RestaurantConnected {
    pub leader_identifier: ActorIdentifier,
    // if its a reconnection, the orders info is Some
    pub info: Option<RestaurantOrdersInfo>,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct Disconnection {
    pub disconnected_actor: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
#[rtype(result = "()")]
pub struct Order {
    pub restaurant_identifier: ActorIdentifier,
    pub restaurant_position: Position,
    // id del comensal que hizo el pedido
    pub customer_identifier: ActorIdentifier,
    pub customer_position: Position,
    pub total_amount: usize,
    // id del repartido asignado (None si no se asignó todavia)
    pub assigned_rider: Option<ActorIdentifier>,
    pub state: OrderState,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct PaymentAuthorization {
    pub customer: ActorIdentifier,
    pub restaurant: ActorIdentifier, // restaurante dnde e hzo el peddo
    pub monto: usize,
    pub datos_tarjeta: String, // datos de la tarjeta
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct PaymentAuthorizationResponse {
    pub customer: ActorIdentifier,
    // true si se autorizó el pago, false si no
    pub authorized: bool,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RefundPayment {
    pub customer: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct PaymentRefunded {}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct OrderInPreparation {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
// mensaje que envía el restaurante al comensal cuando su pedido esta listo
pub struct OrderReady {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct SearchRider {
    pub order: Order,
    // true si se autorizó el pago, false si no
    pub is_retry: bool,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct OrderCancelled {
    pub reason: CancellationReason,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct DeliveryOffer {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct AcceptDelivery {
    pub rider: ActorIdentifier,
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct DeliveryConfirmation {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct PickupOrder {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct OrderDelivered {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct CancelOrder {
    pub order: Order,
    pub reason: CancellationReason,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct ReleasePayment {
    pub customer: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct PaymentReleased {
    pub amount: usize,
    pub customer: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RiderStatus {
    pub rider: ActorIdentifier,
    pub state: RiderState,
    pub position: Position,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct NewRider {
    pub rider: ActorIdentifier,
    pub position: Position,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RiderConnected {
    pub leader: ActorIdentifier,
    pub rider_state: RiderState,
    pub position: Position,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct RiderReconnected {
    pub order: Order,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct InitialBackup {
    pub restaurant: ActorIdentifier,
    pub position: Option<Position>,
    pub info: RestaurantOrdersInfo,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct BackupUpdate {
    pub order: Order,
    pub new_state: OrderState,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct Election {
    pub restaurant: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct Coordinator {
    pub new_leader: ActorIdentifier,
}

#[derive(Message, Serialize, Deserialize, Debug, Clone)]
#[rtype(result = "()")]
pub struct OkElection {}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", content = "data")]
pub enum PedidosRustMessage {
    NewCustomer(NewCustomer),
    CustomerConnected(CustomerConnected),
    NewRestaurant(NewRestaurant),
    RestaurantConnected(RestaurantConnected),
    AvailableRestaurants(AvailableRestaurants),
    PaymentAuthorization(PaymentAuthorization),
    PaymentAuthorizationResponse(PaymentAuthorizationResponse),
    ReleasePayment(ReleasePayment),
    PaymentReleased(PaymentReleased),
    Order(Order),
    SearchRider(SearchRider),
    DeliveryOffer(DeliveryOffer),
    OrderCancelled(OrderCancelled),
    OrderReady(OrderReady),
    OrderInPreparation(OrderInPreparation),
    AcceptDelivery(AcceptDelivery),
    DeliveryConfirmation(DeliveryConfirmation),
    RefundPayment(RefundPayment),
    PaymentRefunded(PaymentRefunded),
    NewRider(NewRider),
    RiderConnected(RiderConnected),
    RiderStatus(RiderStatus),
    RiderReconnected(RiderReconnected),
    InitialBackup(InitialBackup),
    BackupUpdate(BackupUpdate),
    PickupOrder(PickupOrder),
    OrderDelivered(OrderDelivered),
    Disconnection(Disconnection),
    Election(Election),
    OkElection(OkElection),
    Coordinator(Coordinator),
    CancelOrder(CancelOrder),
}
