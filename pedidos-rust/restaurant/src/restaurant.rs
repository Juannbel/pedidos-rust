use std::any::Any;
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use actix_async_handler::async_handler;
use common::pedidos_rust_messages::{AcceptDelivery, Coordinator, DeliveryConfirmation, Election, InitialBackup, OkElection, OrderDelivered, OrderReady, PaymentAuthorizationResponse, PaymentRefunded, PaymentReleased, PickupOrder, ReleasePayment};
use common::{actor_identifier::{ActorIdentifier, ActorType}, common_states::{CancellationReason, OrderState, RestaurantOrdersInfo, RiderState}, config::{Config, Position}, messages, messages::{ReceivedMessage, SendMessageToActor, SendMessageToGreaterRestaurants}, pedidos_rust_messages::{
    AvailableRestaurants, CancelOrder, CustomerConnected, Disconnection, NewCustomer,
    NewRestaurant, NewRider, Order, OrderCancelled, OrderInPreparation, PedidosRustMessage,
    RestaurantConnected, RiderConnected, RiderStatus, SearchRider, DeliveryOffer
}, tcp_connections::TcpConnections};
use rand::{rng, Rng};
use std::collections::{HashMap, HashSet};
use tokio::time::{Duration, sleep};
use common::config::ActorInfo;
use common::messages::Broadcast;

#[derive(Default)]
pub struct LeaderInfo {
    pub restaurants_orders_info: HashMap<ActorIdentifier, RestaurantOrdersInfo>,
    pub connected_riders: HashMap<ActorIdentifier, (RiderState, Position)>,
    pub restaurants_position: HashMap<ActorIdentifier, Position>,
}

pub(crate) struct Restaurant {
    actor_identifier: ActorIdentifier,
    orders_info: RestaurantOrdersInfo,
    received_ok_from_election : bool,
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
                received_ok_from_election : false,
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

    fn check_customer_has_an_order(&mut self, customer_identifier: &ActorIdentifier, customer_position : &Position) {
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
                .into_iter()
                .filter(|restaurant| {
                    restaurant.1.distance_to(*customer_position) < 15
                })
                .collect(),
        };

        println!(
            "Le envio los restaurantes disponibles al customer: {}",
            customer_identifier
        );

        self.send_message(
            *customer_identifier,
            PedidosRustMessage::AvailableRestaurants(availables),
        )
    }

    fn check_rider_already_connected(&mut self, rider_identifier: &ActorIdentifier, position: Position) {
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
            .or_insert((RiderState::Free(position), position));
        let rider_state_and_pos = riders_info
            .get(rider_identifier)
            .cloned()
            .expect("Rider state should be present");
        self.send_message(
            *rider_identifier,
            PedidosRustMessage::RiderConnected(RiderConnected {
                leader: self.actor_identifier,
                rider_state: rider_state_and_pos.0,
                position: rider_state_and_pos.1,
            }),
        );
    }

    fn broadcast_coordinator (&mut self) {
        let coordinator_msg = PedidosRustMessage::Coordinator(Coordinator{
            new_leader : self.actor_identifier,
        });

        let broadcast_msg = Broadcast {
            message: coordinator_msg,
        };

        self.connections.do_send(broadcast_msg);
    }
    fn send_election_to_bigger_id_restaurants(&mut self, ctx: &mut Context<Self>) {
        if self.leader_identifier.is_none() {
            // Ya hice esto antes cuando lo pase a none
            return;
        }

        self.leader_identifier = None;

        let to_greater = SendMessageToGreaterRestaurants {
            message: PedidosRustMessage::Election(Election {
                restaurant : self.actor_identifier
                })
        };

        self.connections.do_send(to_greater);

        ctx.run_later(Duration::from_secs(2), |restaurant, _ctx| {
            if !restaurant.received_ok_from_election {
                println!("Soy el nuevo lider, le voy a avisar a todos para que sepan");
                restaurant.leader_info = Some(LeaderInfo::default());
                restaurant.leader_identifier = Some(restaurant.actor_identifier);
                restaurant.received_ok_from_election = false;
                restaurant.broadcast_coordinator();
            }
        });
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
                self.check_customer_has_an_order(&msg.identifier, &msg.position);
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
                self.check_rider_already_connected(&msg.rider, msg.position);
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

impl Handler<Order> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Order, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Arrive order from customer: {:?}, position: {:?}, rider: {:?}",
            msg.customer_identifier, msg.customer_position, msg.assigned_rider
        );

        let customer_id_clone = msg.clone().customer_identifier;
        let mut rng = rng();
        let out_of_stock = rng.random_bool(0.1);
        if out_of_stock {
            println!("No stock for preparing that order");
            self.send_message(
                customer_id_clone,
                PedidosRustMessage::OrderCancelled(OrderCancelled {
                    reason: CancellationReason::OutOfStock,
                }),
            );
            return;
        }


        // Ver aca de no hacer nada hasta que llegue el pago
        ctx.address().do_send(OrderInPreparation {
            order: msg
        });

    }
}

#[async_handler]
impl Handler<OrderInPreparation> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: OrderInPreparation, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Starting the preparation of the order for {:?}",
            msg.order.customer_identifier
        );

        let mut order = msg.order.clone();
        order.state = OrderState::PreparingOrder;
        let response_message = OrderInPreparation {
            order: order.clone(),
        };
        self.send_message(
            order.customer_identifier,
            PedidosRustMessage::OrderInPreparation(response_message),
        );

        self.orders_info
            .orders_in_preparation
            .insert(msg.order.customer_identifier, order.clone());

        //ctx.address().do_send(response_message);
        //if !self.is_leader() {
            // ACA le avisaría al lider que ahora esta en preparacion
            // Le tengo que actualizar al lider y si no mandar al backup
            // self.send_message(
            //     self.leader_identifier.unwrap(),
            //
            // )
        //}
        // podria ver si tenia mensajes para enviar al lider y enviarlos

        _ctx.run_later(Duration::from_secs(5), |_, ctx| {
            ctx.address().do_send(OrderReady {
                order,
            })
        });
    }
}

impl Handler<OrderReady> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: OrderReady, ctx: &mut Self::Context) -> Self::Result {
        println!(
            "Finished the preparation of the order for {}",
            msg.order.customer_identifier
        );

        let mut order = self.orders_info.orders_in_preparation.remove(&msg.order.customer_identifier);
        if order.is_none() {
            println!("No tengo esa orden");
            return;
        }

        let mut order = order.expect("Checked for none");

        //let mut order = msg.clone();
        order.state = OrderState::ReadyOrder;
        let response_message = OrderReady {
            order: order.clone(),
        };
        self.send_message(
            order.customer_identifier,
            PedidosRustMessage::OrderReady(response_message),
        );

        self.orders_info
            .orders_ready_for_pickup
            .insert(msg.order.customer_identifier, order.clone());

        let search = SearchRider {
            order,
            is_retry: false,
        };

        if !self.is_leader() {
            let msg = PedidosRustMessage::SearchRider(search);
            if let Some(leader) = self.leader_identifier {
                // ACA le avisaría al lider que ahora esta ready
                // y le mando tambien para que me busque un rider
                // Le tengo que actualizar al lider y si no mandar al backup
                // self.send_message(
                //     self.leader_identifier.unwrap(),
                //
                // )
                self.send_message(
                    leader,
                    msg
                )
            } else {
                println!("No hay lider pero yo busco rider, RESOLVER LUEGO");
            }
        } else {
            ctx.address().do_send(search);
        }

        // Aca a los 5 segundos o algo asi, ver que la orden ya tenga un rider asignado
        // Si no, volver a buscar
        //ctx.run_later()
    }
}

impl Handler<SearchRider> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: SearchRider, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader() {
            println!("No debería haber recibido esto");
            return;
        }

        println!(
            "Parece que estan buscando un rider para: {}",
            msg.order.customer_identifier
        );

        let leader_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader");

        let restaurant_position = msg.order.restaurant_position;

        for (rider, state_and_position) in leader_info.connected_riders.clone() {
            if let RiderState::Free(_) = state_and_position.0 {
                println!("{} esta libre", rider);
                let position = state_and_position.1;
                // HORRIBLE pero sino tengo que ver cual es mayor y restarlo al menos, todas las posiciones pueden ser i32 el dia de mañana
                let distance = position.distance_to(self.position);
                if distance < 15 {
                    println!("Esta bastante cerca, a tan solo {}. Le mando un offer", distance);
                    let offer = DeliveryOffer {
                        order: msg.order.clone()
                    };
                    self.send_message(
                        rider,
                        PedidosRustMessage::DeliveryOffer(offer),
                    )
                } else {
                    println!("Esta lejisimo, a {}", distance);
                }
            }
        }

        println!("Enviadas todas las ofertas de laburito");
    }
}

impl Handler<AcceptDelivery> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: AcceptDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        println!("{} quiere tomar la orden de {}", msg.rider, msg.order.customer_identifier);
        let for_pickup = self.orders_info.orders_ready_for_pickup.remove(&msg.order.customer_identifier);
        if let Some(mut order_for_pickup) = for_pickup {
            if order_for_pickup.assigned_rider.is_none() {
                println!("No hay rider asignado para esa orden, lo asigno");
                order_for_pickup.assigned_rider = Some(msg.rider);
            }
            // Con esto resuelvo los dos casos, si no era none, va a ver que el no es el rider asignado
            // si era, va a ser el
            let confirmation = DeliveryConfirmation {
                order: order_for_pickup.clone()
            };
            self.orders_info.orders_ready_for_pickup.insert(order_for_pickup.customer_identifier, order_for_pickup);
            self.send_message(msg.rider, PedidosRustMessage::DeliveryConfirmation(confirmation));
        } else {
            println!("Ni siquiera la tengo para pickup, capaz ya se la llevo otro o se confundio el tipo, se la doy como vino, con el None");
            let rejected = DeliveryConfirmation {
                order: msg.order.clone(),
            };
            self.send_message(msg.rider, PedidosRustMessage::DeliveryConfirmation(rejected));
        }
    }
}

impl Handler<PickupOrder> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: PickupOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Ahi se llevan la orden de {}", msg.order.customer_identifier);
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
        if !self.is_leader() {
            // Me avisan que mi cliente saco la orden y espera el refund, el lider ya se encargo de eso
            remove_order_from_orders_info(&mut self.orders_info, &msg.order.customer_identifier);
            return;
        }

        let orders_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader")
            .restaurants_orders_info
            .get_mut(&msg.order.restaurant_identifier);

        if let Some(res_orders) = orders_info {
            remove_order_from_orders_info(res_orders, &msg.order.customer_identifier);
        }

        println!("Order was canceled, reason: {:?}", msg.reason);
        let customer = msg.order.customer_identifier.clone();
        self.send_message(
            msg.order.restaurant_identifier,
            PedidosRustMessage::CancelOrder(msg)
        );
        // Aca se tendria que mandar al gatway
        self.send_message(
            customer,
            PedidosRustMessage::PaymentRefunded(PaymentRefunded {}),
        );
    }
}

impl Handler<RiderStatus> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RiderStatus, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_leader() {
            println!(
                "{} is now {} at position ({}, {})",
                msg.rider, msg.state, msg.position.0, msg.position.1
            );
            let leader_info = self
                .leader_info
                .as_mut()
                .expect("Already check that I'm the leader");
            leader_info.connected_riders.insert(msg.rider, (msg.state, msg.position));
        }
    }
}

impl Handler<OrderDelivered> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: OrderDelivered, _ctx: &mut Context<Self>) -> Self::Result {
        self.orders_info.picked_up_orders.remove(&msg.order.customer_identifier);
        if self.is_leader() {
            // le quiero mandar a mi replica
        } else {
            // le mando al lider para que actualice el backup que tiene de mi
        }

        // Que me liberen el pago
        self.send_message(ActorIdentifier::new(0, ActorType::Gateway), PedidosRustMessage::ReleasePayment(
            ReleasePayment {
                customer: msg.order.customer_identifier
            }
        ))
    }
}

impl Handler<Disconnection> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, ctx: &mut Context<Self>) -> Self::Result {
        println!("Disconnected actor: {}", msg.disconnected_actor);
        // Ver si en realidad hay que guardarse algo si era un rider

        if self.leader_identifier == Some(msg.disconnected_actor) {
            println!("Se desconecto el lider, voy a iniciar la eleccion");
            self.send_election_to_bigger_id_restaurants(ctx);
        }

        if self.is_leader() {
            if msg.disconnected_actor.actor_type == ActorType::Restaurant {
                self.leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .restaurants_position
                    .remove(&msg.disconnected_actor);
            }
        }

    }
}

impl Handler<Coordinator> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Tenemos un nuevo coordinator, el grande de {}", msg.new_leader);
        self.leader_identifier = Some(msg.new_leader);
        self.received_ok_from_election = false;
        self.send_message(msg.new_leader, PedidosRustMessage::InitialBackup(InitialBackup{
            restaurant: self.actor_identifier,
            info: self.orders_info.clone(),
        }));
    }
}

impl Handler<OkElection> for Restaurant {
    type Result = ();
    fn handle(&mut self, _msg: OkElection, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Recibi un OkElection, hay alguien con mayor id para ser lider :(");

        self.received_ok_from_election = true;
    }
}

impl Handler<Election> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Election, ctx: &mut Context<Self>) -> Self::Result {
        println!("Recibi mensaje election de: {}", msg.restaurant);

        if self.actor_identifier.id > msg.restaurant.id {
            println!("Soy mas grande, asi que el voy a decir ok, que sigo yo, que no se preocupe");
            self.send_message(msg.restaurant, PedidosRustMessage::OkElection(OkElection{}));
            self.send_election_to_bigger_id_restaurants(ctx);
        }
    }
}

impl Handler<InitialBackup> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: InitialBackup, _ctx: &mut Context<Self>) -> Self::Result {
        if self.leader_info.is_none() {
            return;
        }
        let leader_info = self.leader_info.as_mut().unwrap();
        leader_info.restaurants_orders_info.insert(msg.restaurant, msg.info);
        println!("Recibi el backup de: {}", msg.restaurant);

    }
}

impl Handler<PaymentReleased> for Restaurant {
    type Result = ();

    fn handle(&mut self, msg: PaymentReleased, _ctx: &mut Self::Context) -> Self::Result {
        println!("Recibi {} pesos por la orden de {}", msg.amount, msg.customer);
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
            PedidosRustMessage::PaymentReleased(payment_released) => ctx.address().do_send(payment_released),
            PedidosRustMessage::Order(order) => ctx.address().do_send(order),
            PedidosRustMessage::SearchRider(search_rider) =>ctx.address().do_send(search_rider),
            PedidosRustMessage::AcceptDelivery(accept_delivery) =>ctx.address().do_send(accept_delivery),
            PedidosRustMessage::PickupOrder(pickup_order) =>ctx.address().do_send(pickup_order),
            PedidosRustMessage::Election(election) =>ctx.address().do_send(election),
            PedidosRustMessage::Coordinator(coordinator) =>ctx.address().do_send(coordinator),
            PedidosRustMessage::OkElection(ok_coordinator) =>ctx.address().do_send(ok_coordinator),
            PedidosRustMessage::InitialBackup(initial_backup) =>ctx.address().do_send(initial_backup),
            //PedidosRustMessage::BackupUpdate(backup_update) =>ctx.address().do_send(backup_update),
            PedidosRustMessage::CancelOrder(cancel_order) => ctx.address().do_send(cancel_order),
            PedidosRustMessage::OrderDelivered(order_delivered) => ctx.address().do_send(order_delivered),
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
            self.broadcast_coordinator();
        }
    }
}
