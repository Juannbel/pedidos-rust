use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::common_states::RestaurantOrdersInfo;
use common::config::{Config, Position};
use common::{
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{
        AvailableRestaurants, Disconnection, NewCustomer, NewRestaurant, PedidosRustMessage,
        RestaurantConnected,
    },
    tcp_connections::TcpConnections,
};
use std::collections::HashMap;

pub(crate) struct Restaurant {
    actor_identifier: ActorIdentifier,
    order_info: RestaurantOrdersInfo,
    // Info about connected restaurants, just for leader restaurant
    connected_restaurants: HashMap<ActorIdentifier, RestaurantOrdersInfo>, 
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
        if self.connected_restaurants.contains_key(restaurant_identifier) {
            println!("Restaurant {} is already connected", restaurant_identifier);
            self.send_message(
                *restaurant_identifier,
                PedidosRustMessage::RestaurantConnected(RestaurantConnected {
                    leader_identifier: self.actor_identifier,
                    info: self.connected_restaurants.get(restaurant_identifier).cloned(),
                }),
            );
        } else {
            self.connected_restaurants.insert(
                *restaurant_identifier,
                RestaurantOrdersInfo::default(),
            );
            println!("Restaurant {} connected", restaurant_identifier);
            self.send_message(
            *restaurant_identifier, 
            PedidosRustMessage::RestaurantConnected(RestaurantConnected {
                leader_identifier: self.actor_identifier,
                info: None,
            })
        );

        }
    }   
}
impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_id) = self.leader_identifier {
            if leader_id == self.actor_identifier {
                println!(
                    "New {} en x: {} e y: {}",
                    msg.identifier, msg.position.0, msg.position.1
                );
                let available = AvailableRestaurants {
                    leader: self.actor_identifier,
                    restaurants: self.connected_restaurants.clone().into_keys().collect(),
                };

                self.send_message(
                    msg.identifier,
                    PedidosRustMessage::AvailableRestaurants(available),
                )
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
                    "New {} en x: {} e y: {}",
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

impl Handler<RestaurantConnected> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RestaurantConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Now I know who the leader is: {}", msg.leader_identifier);
        self.leader_identifier = Some(msg.leader_identifier);
        // podria ver si tenia mensajes para enviar al lider y enviarlos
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
            PedidosRustMessage::CustomerConnected(customer_connected) => ctx.address().do_send(customer_connected),
            PedidosRustMessage::NewRestaurant(new_restaurant) => ctx.address().do_send(new_restaurant),
            PedidosRustMessage::RestaurantConnected(restaurant_connected) => ctx.address().do_send(restaurant_connected),
            PedidosRustMessage::NewRider(new_rider) => ctx.address().do_send(new_rider),
            PedidosRustMessage::RiderConnected(rider_connected) => ctx.address().do_send(rider_connected),
            PedidosRustMessage::Disconnection(disconnection) => ctx.address().do_send(disconnection),
            PedidosRustMessage::PaymentAuthorizationResponse(payment_response) =>ctx.address().do_send(payment_response),
            PedidosRustMessage::Order(order) =>ctx.address().do_send(order),
            PedidosRustMessage::SearchRider(search_rider) =>ctx.address().do_send(search_rider),            
            PedidosRustMessage::AcceptDelivery(accept_delivery) =>ctx.address().do_send(accept_delivery),            
            PedidosRustMessage::PickupOrder(pickup_order) =>ctx.address().do_send(pickup_order),            
            PedidosRustMessage::BackupUpdate(backup_update) =>ctx.address().do_send(backup_update),            
            PedidosRustMessage::Election(election) =>ctx.address().do_send(election),            
            PedidosRustMessage::Coordinator(coordinator) =>ctx.address().do_send(coordinator),            
            PedidosRustMessage::OkCoordinator(ok_coordinator) =>ctx.address().do_send(ok_coordinator),            
            PedidosRustMessage::InitialBackup(initial_backup) =>ctx.address().do_send(initial_backup),            
            PedidosRustMessage::CancelOrder(cancel_order) =>ctx.address().do_send(cancel_order),            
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
        }
    }
}
