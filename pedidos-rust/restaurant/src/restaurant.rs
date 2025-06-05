use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::common_states::{RestaurantOrdersInfo, RiderState};
use common::config::{Config, Position};
use common::pedidos_rust_messages::{NewRider, RiderConnected, RiderStatus};
use common::{
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{
        AvailableRestaurants, Disconnection, NewCustomer, NewRestaurant, PedidosRustMessage,
        RestaurantConnected, CustomerConnected, Order
    },
    tcp_connections::TcpConnections,
};
use std::collections::HashMap;

pub(crate) struct Restaurant {
    actor_identifier: ActorIdentifier,
    order_info: RestaurantOrdersInfo,
    // Info about connected restaurants, just for leader restaurant
    connected_restaurants: HashMap<ActorIdentifier, RestaurantOrdersInfo>, 
    connected_riders: HashMap<ActorIdentifier, RiderState>, 
    position: Position,
    first_restaurant_identifier: Option<ActorIdentifier>,
    connections: Addr<TcpConnections>,
    leader_identifier: Option<ActorIdentifier>,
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
                order_info: RestaurantOrdersInfo::default(),
                connected_restaurants: HashMap::new(),
                connected_riders: HashMap::new(),
                position: actor_info.position,
                first_restaurant_identifier,
                connections: connections.start(),
                leader_identifier: None,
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

    fn check_restaurant_already_connected(&mut self, restaurant_identifier: &ActorIdentifier){
        let result = self.connected_restaurants.get(restaurant_identifier).cloned();
        self.connected_restaurants.entry(*restaurant_identifier).or_insert(RestaurantOrdersInfo::default());
        self.send_message(
            *restaurant_identifier,
            PedidosRustMessage::RestaurantConnected(RestaurantConnected {
                leader_identifier: self.actor_identifier,
                info: result,
            }),
        );
    }   

    fn customer_already_connected(&mut self, customer_identifier: &ActorIdentifier) -> Option<Order> {
        for (_restaurant_identifier, orders_info) in self.connected_restaurants.iter() {
            if let Some(found_order) = orders_info.unconfirmed_orders.get(&customer_identifier.id)
            .or_else(|| orders_info.orders_in_preparation.get(&customer_identifier.id))
            .or_else(|| orders_info.orders_ready_for_pickup.get(&customer_identifier.id))
            .or_else(|| orders_info.picked_up_orders.get(&customer_identifier.id)) {
                return Some(found_order.clone());
            }
        }
        None
    }

    fn check_customer_has_an_order(&mut self, customer_identifier: &ActorIdentifier){
        
        if let Some(order) = self.customer_already_connected(customer_identifier) {
            println!("Customer {} has an order at restaurant {}", customer_identifier, customer_identifier);
            self.send_message(
                *customer_identifier,
                PedidosRustMessage::CustomerConnected(CustomerConnected {
                    leader: self.actor_identifier,
                    order: order.clone(),
                }),
            );
            return;
        }

        let available = AvailableRestaurants {
            leader: self.actor_identifier,
            restaurants: self.connected_restaurants.clone().into_keys().collect(),
        };
        self.send_message(
            *customer_identifier,
            PedidosRustMessage::AvailableRestaurants(available),
        )
    }   

    fn check_rider_already_connected(&mut self, rider_identifier: &ActorIdentifier){
        self.connected_riders.entry(*rider_identifier).or_insert(RiderState::Free(Position(0, 0)));
        self.send_message(
            *rider_identifier,
            PedidosRustMessage::RiderConnected(RiderConnected {
                    leader: self.actor_identifier,
                    rider_state: self.connected_riders.get(rider_identifier).cloned().expect("Rider state should be present"),
                }),
        );
    }   
}

impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_id) = self.leader_identifier {
            if leader_id == self.actor_identifier {
                println!(
                    "New customer {} en x: {} e y: {}",
                    msg.identifier, msg.position.0, msg.position.1
                );
                self.check_customer_has_an_order(&msg.identifier);
            } else {
                self.send_message(leader_id, PedidosRustMessage::NewCustomer(msg));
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
        // podria ver si tenia mensajes para enviar al lider y enviarlos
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
            self.connected_riders.insert(msg.rider, msg.state);
        } 
    }
}

impl Handler<Disconnection> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_leader() {
            return;
        }
        println!("Disconnected actor: {}", msg.disconnected_actor);
        if msg.disconnected_actor.actor_type == ActorType::Restaurant {
            self.connected_restaurants.remove(&msg.disconnected_actor);
        }
    }
}

impl Handler<ReceivedMessage> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::NewCustomer(new_customer) => ctx.address().do_send(new_customer),
            PedidosRustMessage::NewRider(new_rider) => ctx.address().do_send(new_rider),
            PedidosRustMessage::NewRestaurant(new_restaurant) => ctx.address().do_send(new_restaurant),
            PedidosRustMessage::RestaurantConnected(restaurant_connected) => ctx.address().do_send(restaurant_connected),
            PedidosRustMessage::RiderStatus(rider_status) => ctx.address().do_send(rider_status),
            PedidosRustMessage::Disconnection(disconnection) => ctx.address().do_send(disconnection),
            //PedidosRustMessage::PaymentAuthorizationResponse(payment_response) =>ctx.address().do_send(payment_response),
            //PedidosRustMessage::Order(order) =>ctx.address().do_send(order),
            //PedidosRustMessage::SearchRider(search_rider) =>ctx.address().do_send(search_rider),            
            //PedidosRustMessage::AcceptDelivery(accept_delivery) =>ctx.address().do_send(accept_delivery),            
            //PedidosRustMessage::PickupOrder(pickup_order) =>ctx.address().do_send(pickup_order),            
            //PedidosRustMessage::BackupUpdate(backup_update) =>ctx.address().do_send(backup_update),            
            //PedidosRustMessage::Election(election) =>ctx.address().do_send(election),            
            //PedidosRustMessage::Coordinator(coordinator) =>ctx.address().do_send(coordinator),            
            //PedidosRustMessage::OkCoordinator(ok_coordinator) =>ctx.address().do_send(ok_coordinator),            
            //PedidosRustMessage::InitialBackup(initial_backup) =>ctx.address().do_send(initial_backup),            
            //PedidosRustMessage::BackupUpdate(backup_update) =>ctx.address().do_send(backup_update),
            //PedidosRustMessage::CancelOrder(cancel_order) =>ctx.address().do_send(cancel_order),            
            _ => println!("Unexpected message"),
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
            self.leader_identifier = Some(self.actor_identifier);
            self.connected_restaurants.insert(
                self.actor_identifier,
                RestaurantOrdersInfo::default(),
            );
        }
    }
}
