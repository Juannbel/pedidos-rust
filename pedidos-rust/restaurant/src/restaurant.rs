use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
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
    connected_restaurants: HashMap<ActorIdentifier, Position>,
    position: common::config::Position,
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
        let mut connected_restaurants = HashMap::new();
        connected_restaurants.insert(actor_identifier, actor_info.position);
        let my_addr = Restaurant::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                actor_identifier,
                connected_restaurants,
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
                    restaurants: self.connected_restaurants.clone().into_keys().collect(),
                };

                self.send_message(
                    msg.identifier,
                    PedidosRustMessage::AvailableRestaurants(available),
                )
            } else {
                self.send_message(leader_id, PedidosRustMessage::NewCustomer(msg));
            }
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
                self.connected_restaurants
                    .insert(msg.identifier, msg.restaurant_position);
                let connected = RestaurantConnected { leader_identifier };
                self.send_message(
                    msg.identifier,
                    PedidosRustMessage::RestaurantConnected(connected),
                );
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
            PedidosRustMessage::NewRestaurant(new_restaurant) => {
                ctx.address().do_send(new_restaurant)
            }
            PedidosRustMessage::RestaurantConnected(restaurant_connected) => {
                ctx.address().do_send(restaurant_connected)
            }
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection)
            }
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
