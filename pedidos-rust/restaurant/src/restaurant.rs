use actix::{Actor, Addr, AsyncContext, Context, Handler};
use actix_async_handler::async_handler;
use common::pedidos_rust_messages::{OrderReady, PaymentRefunded};
use common::{
    actor_identifier::{ActorIdentifier, ActorType},
    common_states::{CancellationReason, OrderState, RestaurantOrdersInfo, RiderState},
    config::{Config, Position},
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{
        AvailableRestaurants, CancelOrder, CustomerConnected, Disconnection, NewCustomer,
        NewRestaurant, NewRider, Order, OrderCancelled, OrderInPreparation, PedidosRustMessage,
        RestaurantConnected, RiderConnected, RiderStatus,
    },
    tcp_connections::TcpConnections,
};
use rand::Rng;
use std::collections::HashMap;
use tokio::time::{Duration, sleep};

#[derive(Default)]
pub struct LeaderInfo {
    pub restaurants_orders_info: HashMap<ActorIdentifier, RestaurantOrdersInfo>,
    pub connected_riders: HashMap<ActorIdentifier, RiderState>,
    pub restaurants_position: HashMap<ActorIdentifier, Position>,
}

pub(crate) struct Restaurant {
    actor_identifier: ActorIdentifier,
    orders_info: RestaurantOrdersInfo,
    // Info about connected restaurants, just for leader restaurant
    position: Position,
    first_restaurant_identifier: Option<ActorIdentifier>,
    connections: Addr<TcpConnections>,
    leader_identifier: Option<ActorIdentifier>,
    // connected_riders: HashMap<ActorIdentifier, RiderState>,
    leader_info: Option<LeaderInfo>,
    backup_info: Option<(ActorIdentifier, RestaurantOrdersInfo)>,
}

impl Restaurant {
    pub async fn new(id: usize, config: Config) -> Result<Addr<Restaurant>, String> {
        let actor_identifier = ActorIdentifier::new(id, ActorType::Restaurant);
        let actor_info = config
            .get_info_for(&actor_identifier)
            .ok_or("Actor info not found in config")?;
        let mut connections = TcpConnections::new(actor_identifier, config)
            .await
            .map_err(|_| "Id already in use".to_string())?;

        let first_restaurant_identifier = connections.connect_to_restaurant().await;
        let my_addr = Restaurant::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                actor_identifier,
                orders_info: RestaurantOrdersInfo::default(),
                position: actor_info.position,
                first_restaurant_identifier,
                connections: connections.start(),
                leader_identifier: None,
                leader_info: None,
                backup_info: None,
            }
        });

        Ok(my_addr)
    }

    fn send_message(&mut self, to_identifier: ActorIdentifier, msg: PedidosRustMessage) {
        self.connections.do_send(SendMessageToActor {
            actor_identifier: to_identifier,
            message: msg,
        })
    }

    fn is_leader(&self) -> bool {
        self.leader_identifier == Some(self.actor_identifier)
    }

    fn check_restaurant_already_connected(&mut self, restaurant_identifier: &ActorIdentifier) {
        if !self.is_leader() {
            return;
        }
        let leader_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader");
        let restaurants_info = &mut leader_info.restaurants_orders_info;
        let result = restaurants_info.get(restaurant_identifier).cloned();
        restaurants_info.entry(*restaurant_identifier).or_default();
        self.send_message(
            *restaurant_identifier,
            PedidosRustMessage::RestaurantConnected(RestaurantConnected {
                leader_identifier: self.actor_identifier,
                info: result,
            }),
        );
    }

    fn customer_already_connected(
        &mut self,
        customer_identifier: &ActorIdentifier,
    ) -> Option<Order> {
        if !self.is_leader() {
            return None;
        }
        for (_restaurant_identifier, orders_info) in
            self.leader_info.as_ref()?.restaurants_orders_info.iter()
        {
            if let Some(found_order) = orders_info
                .unconfirmed_orders
                .get(customer_identifier)
                .or_else(|| orders_info.orders_in_preparation.get(customer_identifier))
                .or_else(|| orders_info.orders_ready_for_pickup.get(customer_identifier))
                .or_else(|| orders_info.picked_up_orders.get(customer_identifier))
            {
                return Some(found_order.clone());
            }
        }
        None
    }

    fn check_customer_has_an_order(&mut self, customer_identifier: &ActorIdentifier) {
        if !self.is_leader() {
            return;
        }
        if let Some(order) = self.customer_already_connected(customer_identifier) {
            println!(
                "Customer {} has an order at restaurant {}",
                customer_identifier, customer_identifier
            );
            self.send_message(
                *customer_identifier,
                PedidosRustMessage::CustomerConnected(CustomerConnected {
                    leader: self.actor_identifier,
                    order: order.clone(),
                }),
            );
            return;
        }

        let availables = AvailableRestaurants {
            leader: self.actor_identifier,
            restaurants: self
                .leader_info
                .as_ref()
                .expect("Already check that I'm the leader")
                .restaurants_position
                .clone()
                .into_keys()
                .collect(),
        };
        println!(
            "Le envio los restaurantes disponibles al customer: {:?}",
            customer_identifier
        );
        self.send_message(
            *customer_identifier,
            PedidosRustMessage::AvailableRestaurants(availables),
        )
    }

    fn check_rider_already_connected(&mut self, rider_identifier: &ActorIdentifier) {
        if !self.is_leader() {
            return;
        }
        let leader_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader");
        let riders_info = &mut leader_info.connected_riders;
        riders_info
            .entry(*rider_identifier)
            .or_insert(RiderState::Free(Position(0, 0)));
        let rider_state = riders_info
            .get(rider_identifier)
            .cloned()
            .expect("Rider state should be present");
        self.send_message(
            *rider_identifier,
            PedidosRustMessage::RiderConnected(RiderConnected {
                leader: self.actor_identifier,
                rider_state,
            }),
        );
    }
}

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_id) = self.leader_identifier {
            if self.is_leader() {
                println!(
                    "New customer {} en x: {} e y: {}",
                    msg.identifier, msg.position.0, msg.position.1
                );
                self.check_customer_has_an_order(&msg.identifier);
            } else {
                println!("no soy el lider y me llegó el newCustomer, lo reenvio al leader");
                self.send_message(
                    leader_id,
                    PedidosRustMessage::NewCustomer(NewCustomer {
                        identifier: msg.identifier,
                        position: msg.position,
                    }),
                );
            }
        } else {
            // probablemente haya que guardarse el mensaje de alguna forma
            // y cuando sepamos quien es el lider lo reenviamos
            println!("No leader yet");
        }
    }
}

impl Handler<NewRestaurant> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewRestaurant, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_identifier) = self.leader_identifier {
            if self.is_leader() {
                println!(
                    "New restaurant {} en x: {} e y: {}",
                    msg.identifier, msg.restaurant_position.0, msg.restaurant_position.1
                );
                self.check_restaurant_already_connected(&msg.identifier);
                self.leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .restaurants_position
                    .insert(msg.identifier, msg.restaurant_position);
            } else {
                self.send_message(leader_identifier, PedidosRustMessage::NewRestaurant(msg));
            }
        } else {
            // probablemente haya que guardarse el mensaje de alguna forma
            // y cuando sepamos quien es el lider lo reenviamos
            println!("No leader yet");
        }
    }
}

impl Handler<NewRider> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewRider, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_identifier) = self.leader_identifier {
            if self.is_leader() {
                println!(
                    "New rider {} en x: {} e y: {}",
                    msg.rider, msg.position.0, msg.position.1
                );
                self.check_rider_already_connected(&msg.rider);
            } else {
                self.send_message(leader_identifier, PedidosRustMessage::NewRider(msg));
            }
        } else {
            // probablemente haya que guardarse el mensaje de alguna forma
            // y cuando sepamos quien es el lider lo reenviamos
            println!("No leader yet");
        }
    }
}

impl Handler<RestaurantConnected> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RestaurantConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Now I know who the leader is: {}", msg.leader_identifier);
        self.leader_identifier = Some(msg.leader_identifier);
        if let Some(my_orders) = msg.info {
            println!("I had orders and the leader give those for me");
            self.orders_info = my_orders;
        }

        // podria ver si tenia mensajes para enviar al lider y enviarlos
    }
}

fn ten_percent_true() -> bool {
    let mut rng = rand::rng();
    rng.random_ratio(1, 10) // 1/10 = 10% true
}
impl Handler<Order> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Order, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Arrive order from customer: {:?}, position: {:?}, rider: {:?}",
            msg.customer_identifier, msg.customer_position, msg.assigned_rider
        );
        if ten_percent_true() {
            println!("No stock for preparing that order");
            self.send_message(
                msg.customer_identifier,
                PedidosRustMessage::OrderCancelled(OrderCancelled {
                    reason: CancellationReason::OutOfStock,
                }),
            );
            return;
        }
        let mut order = msg.clone();
        order.state = OrderState::PreparingOrder;
        let response_message = OrderInPreparation {
            order: order.clone(),
        };
        self.send_message(
            order.customer_identifier,
            PedidosRustMessage::OrderInPreparation(response_message.clone()),
        );

        self.orders_info
            .orders_in_preparation
            .insert(msg.customer_identifier, order);
        ctx.address().do_send(response_message);
        if !self.is_leader() {
            // Le tengo que actualizar al lider y si no mandar al backup
            // self.send_message(
            //     self.leader_identifier.unwrap(),
            //
            // )
        }
        // podria ver si tenia mensajes para enviar al lider y enviarlos
    }
}

#[async_handler]
impl Handler<OrderInPreparation> for Restaurant {
    type Result = ();
    async fn handle(&mut self, msg: OrderInPreparation, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Starting the preparation of the order for {:?}",
            msg.order.customer_identifier
        );
        sleep(Duration::from_millis(800)).await;

        let mut order = msg.order.clone();
        order.state = OrderState::ReadyOrder;
        self.send_message(
            order.customer_identifier,
            PedidosRustMessage::OrderReady(OrderReady {}),
        );

        self.orders_info
            .orders_ready_for_pickup
            .insert(order.customer_identifier, order);

        println!(
            "Finished preparation of the order for {:?}",
            msg.order.customer_identifier
        );
        if !self.is_leader() {
            // Le tengo que actualizar al
            // self.send_message(
            //     self.leader_identifier.unwrap(),
            //
            // )
        }
        // podria ver si tenia mensajes para enviar al lider y enviarlos
    }
}

fn remove_order_from_orders_info(info: &mut RestaurantOrdersInfo, identifier: &ActorIdentifier) {
    info.orders_in_preparation.remove(identifier);
    info.orders_ready_for_pickup.remove(identifier);
    info.picked_up_orders.remove(identifier);
}

impl Handler<CancelOrder> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: CancelOrder, _ctx: &mut Context<Self>) -> Self::Result {
        remove_order_from_orders_info(&mut self.orders_info, &msg.order.customer_identifier);

        if !self.is_leader() {
            // Le tengo que informar al leader
        } else {
            // Tengo que sacarlo del backup e informar al backup si eran mios
            let orders_info = self
                .leader_info
                .as_mut()
                .unwrap()
                .restaurants_orders_info
                .get_mut(&msg.order.restaurant_identifier);
            if let Some(res_orders) = orders_info {
                remove_order_from_orders_info(res_orders, &msg.order.customer_identifier);
            }
        }
        println!("Order was canceled, reason: {:?}", msg.reason);
        self.send_message(
            msg.order.customer_identifier,
            PedidosRustMessage::PaymentRefunded(PaymentRefunded {}),
        );
    }
}

impl Handler<RiderStatus> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RiderStatus, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_leader() {
            println!(
                "Rider {} is now {:?} at position ({}, {})",
                msg.rider, msg.state, msg.position.0, msg.position.1
            );
            let leader_info = self
                .leader_info
                .as_mut()
                .expect("Already check that I'm the leader");
            leader_info.connected_riders.insert(msg.rider, msg.state);
        }
    }
}

impl Handler<Disconnection> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Disconnected actor: {}", msg.disconnected_actor);
        if !self.is_leader() {
            return;
        }
        if msg.disconnected_actor.actor_type == ActorType::Restaurant {
            self.leader_info
                .as_mut()
                .unwrap()
                .restaurants_position
                .remove(&msg.disconnected_actor);
        }
    }
}

impl Handler<ReceivedMessage> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::NewCustomer(new_customer) => ctx.address().do_send(new_customer),
            PedidosRustMessage::NewRider(new_rider) => ctx.address().do_send(new_rider),
            PedidosRustMessage::NewRestaurant(new_restaurant) => {
                ctx.address().do_send(new_restaurant)
            }
            PedidosRustMessage::RestaurantConnected(restaurant_connected) => {
                ctx.address().do_send(restaurant_connected)
            }
            PedidosRustMessage::RiderStatus(rider_status) => ctx.address().do_send(rider_status),
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection)
            }
            //PedidosRustMessage::PaymentAuthorizationResponse(payment_response) =>ctx.address().do_send(payment_response),
            PedidosRustMessage::Order(order) => ctx.address().do_send(order),
            //PedidosRustMessage::SearchRider(search_rider) =>ctx.address().do_send(search_rider),
            //PedidosRustMessage::AcceptDelivery(accept_delivery) =>ctx.address().do_send(accept_delivery),
            //PedidosRustMessage::PickupOrder(pickup_order) =>ctx.address().do_send(pickup_order),
            //PedidosRustMessage::Election(election) =>ctx.address().do_send(election),
            //PedidosRustMessage::Coordinator(coordinator) =>ctx.address().do_send(coordinator),
            //PedidosRustMessage::OkCoordinator(ok_coordinator) =>ctx.address().do_send(ok_coordinator),
            //PedidosRustMessage::InitialBackup(initial_backup) =>ctx.address().do_send(initial_backup),
            //PedidosRustMessage::BackupUpdate(backup_update) =>ctx.address().do_send(backup_update),
            PedidosRustMessage::CancelOrder(cancel_order) => ctx.address().do_send(cancel_order),
            _ => println!("Unexpected message: {:?}", msg.message),
        }
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        if let Some(first_restaurant_identifier) = self.first_restaurant_identifier {
            let new_restaurant = NewRestaurant {
                identifier: self.actor_identifier,
                restaurant_position: self.position,
            };

            println!("Sending my info to first restaurant I connected to");
            self.send_message(
                first_restaurant_identifier,
                PedidosRustMessage::NewRestaurant(new_restaurant),
            );
        } else {
            println!("No first_restaurant id detected. Should be leader");
            self.leader_info = Some(LeaderInfo::default());
            self.leader_identifier = Some(self.actor_identifier);
            self.leader_info
                .as_mut()
                .expect("Already checked")
                .restaurants_position
                .insert(self.actor_identifier, self.position);
        }
    }
}
