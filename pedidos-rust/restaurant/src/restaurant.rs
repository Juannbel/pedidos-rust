use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::{
    actor_identifier::{ActorIdentifier, ActorType},
    common_states::{CancellationReason, OrderState, RestaurantOrdersInfo, RiderState},
    config::{Config, Position},
    messages::{Broadcast, ReceivedMessage, SendMessageToActor, SendMessageToGreaterRestaurants},
    pedidos_rust_messages::{
        AcceptDelivery, AvailableRestaurants, BackupUpdate, CancelOrder, Coordinator,
        CustomerConnected, DeliveryConfirmation, DeliveryOffer, Disconnection, Election,
        InitialBackup, NewCustomer, NewRestaurant, NewRider, OkElection, Order, OrderCancelled,
        OrderDelivered, OrderInPreparation, OrderReady, PaymentReleased, PedidosRustMessage,
        PickupOrder, RefundPayment, ReleasePayment, RestaurantConnected, RiderConnected,
        RiderReconnected, RiderStatus, SearchRider,
    },
    tcp_connections::TcpConnections,
};
use log::{debug, info, warn};
use rand::seq::IteratorRandom;
use rand::{Rng, rng};
use std::collections::HashMap;
use std::collections::hash_map::Entry::Vacant;
use tokio::time::Duration;

/// Estructura utilizada por el lider para llevar toda la información relevante a este
#[derive(Default)]
pub struct LeaderInfo {
    /// Backups de los restaurantes
    pub restaurants_orders_info: HashMap<ActorIdentifier, RestaurantOrdersInfo>,
    /// Información de backup y estado de los riders
    pub riders_info: HashMap<ActorIdentifier, (RiderState, Position)>,
    /// Hashmap con los restaurantes que están conectados y sus posiciones
    pub connected_restaurants: HashMap<ActorIdentifier, Position>,
    /// Option con la replica que está utilizando el lider. None si aun no tiene una.
    pub backup_restaurant: Option<ActorIdentifier>,
    /// True si fue elegido hace muy poco tiempo. En cuyo caso esperará para procesar nuevas conexiones
    /// porque puede que todavía no le hayan llegado los backups.
    pub recently_elected: bool,
}

/// Estructura de los restauntes.
pub(crate) struct Restaurant {
    /// Identificacion del restaurant
    actor_identifier: ActorIdentifier,
    /// Direccion del actor restaurant
    my_address: Addr<Restaurant>,
    /// información acerca de sus propias ordenes en curso
    orders_info: RestaurantOrdersInfo,
    /// utilizado para la eleccion de lider
    received_ok_from_election: (usize, bool),
    /// utilizado para saber si estaba conectado antes de una eleccion de lider
    already_connected: bool,
    position: Position,
    first_restaurant_identifier: Option<ActorIdentifier>,
    connections: Addr<TcpConnections>,
    leader_identifier: Option<ActorIdentifier>,
    pending_msg_to_leader: Vec<PedidosRustMessage>,
    // connected_riders: HashMap<ActorIdentifier, RiderState>,
    leader_info: Option<LeaderInfo>,
    // Si soy la replica del lider, esto es Some y tiene su info
    backup_info: Option<(ActorIdentifier, RestaurantOrdersInfo)>,
    gateway: ActorIdentifier,
}

impl Restaurant {
    /// Tiempo que lleva preparar una orden
    const TIME_TO_PREPARE_ORDER: Duration = Duration::from_secs(10);
    /// Los restaurantes disponibles para un customer son los que estén conectados y a menos de esta distancia de él
    const MAX_DISTANCE_TO_OFFER_RESTAURANT: i32 = 15;
    /// Después de este tiempo si no acepto ningún rider vuelvo a buscar
    const TIME_TO_WAIT_FOR_RIDER: Duration = Duration::from_secs(5);
    /// La primera vez que se busque rider se le ofrece a los que estén libres a menos de esta distancia
    const MAX_DISTANCE_TO_OFFER_RIDER: i32 = 15;
    /// Si no se encontró y se busca por segunda vez, se le ofrece a los que estén libres a menos de esta distancia
    const MAX_DISTANCE_TO_OFFER_RIDER_ON_RETRY: i32 = 30;
    /// Probabilidad de que una orden sea cancelada por falta de stock
    const OUT_OF_STOCK_PROBABILITY: f64 = 0.1;

    /// Crea un nuevo actor restaurante dado un id y la configuración del sistema.
    /// En caso de exito, devuelve la dirección de este, si hay algun error, un string indicandolo.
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
                my_address: ctx.address(),
                orders_info: RestaurantOrdersInfo::default(),
                received_ok_from_election: (0, false),
                already_connected: false,
                position: actor_info.position,
                first_restaurant_identifier,
                connections: connections.start(),
                leader_identifier: None,
                leader_info: None,
                backup_info: None,
                pending_msg_to_leader: Vec::new(),
                gateway: ActorIdentifier::new(0, ActorType::Gateway),
            }
        });

        Ok(my_addr)
    }

    /// Envia un mensaje a un actor. En caso de estar dirigido a si mismo, simplemente lo deposita en el buzón.
    /// Sino, se lo pasa a TcpConnections para que se encargue.
    fn send_message(&self, to_identifier: ActorIdentifier, msg: PedidosRustMessage) {
        if to_identifier == self.actor_identifier {
            self.my_address.do_send(ReceivedMessage { message: msg });
        } else {
            self.connections.do_send(SendMessageToActor {
                actor_identifier: to_identifier,
                message: msg,
            })
        }
    }

    /// Devuelve true si el restaurante es el lider.
    fn is_leader(&self) -> bool {
        self.leader_identifier == Some(self.actor_identifier)
    }

    /// Utilizada por el lider, dado un restaurante, se encarga de enviarle la información previa que tenía.
    /// Si es la primera vez que se conecta, le envía None e inicia a generar un backup vacío.
    /// En el otro caso, ya estaba conectado por lo que le envía la información de sus ordenes.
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

    /// Utilizada por el lider, dado un customer, devuelve un Some(order) si ya tenía alguna orden
    /// activa en algun restaurante. None en caso contrario.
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
                .orders_in_preparation
                .get(customer_identifier)
                .or_else(|| orders_info.orders_ready_for_pickup.get(customer_identifier))
                .or_else(|| orders_info.picked_up_orders.get(customer_identifier))
            {
                return Some(found_order.clone());
            }
        }

        if let Some(found_order) = self
            .orders_info
            .orders_in_preparation
            .get(customer_identifier)
            .or_else(|| {
                self.orders_info
                    .orders_ready_for_pickup
                    .get(customer_identifier)
            })
            .or_else(|| self.orders_info.picked_up_orders.get(customer_identifier))
        {
            return Some(found_order.clone());
        }
        None
    }

    /// Utilizada por el lider ante la conexión de un customer/cliente. Se fija si este tiene ya
    /// alguna orden activa, en cuyo caso le informa de esta.
    /// Si no tiene ninguna orden activa, le informa que restaurantes conectados son cercanos al mismo para marcarselos
    /// como disponibles para pedir.
    fn check_customer_has_an_order(
        &mut self,
        customer_identifier: &ActorIdentifier,
        customer_position: &Position,
    ) {
        if !self.is_leader() {
            return;
        }
        if let Some(order) = self.customer_already_connected(customer_identifier) {
            info!(
                "{} ya tenía una orden en {}. Le aviso para que la siga esperando",
                customer_identifier, order.restaurant_identifier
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

        let available = AvailableRestaurants {
            leader: self.actor_identifier,
            restaurants: self
                .leader_info
                .as_ref()
                .expect("Already check that I'm the leader")
                .connected_restaurants
                .clone()
                .into_iter()
                .filter(|restaurant| {
                    restaurant.1.distance_to(*customer_position)
                        < Self::MAX_DISTANCE_TO_OFFER_RESTAURANT
                })
                .collect(),
        };

        debug!(
            "Le envío los restaurantes disponibles al Customer: {}",
            customer_identifier
        );

        self.send_message(
            *customer_identifier,
            PedidosRustMessage::AvailableRestaurants(available),
        )
    }

    /// Usada cuando un rider se conecta. Chequea si el rider ya estaba conectado anteriormente.
    /// Si ya estaba conectado y estaba yendo a buscar una order se le avisa al restaurante que
    /// este repartidor va a ir a buscar la orden. En este caso se le envia al rider el lider, su ultimo
    /// estado y su ultima posicion.
    /// Si no estaba conectado se le envia al rider la info del lider.
    fn check_rider_already_connected(
        &mut self,
        rider_identifier: &ActorIdentifier,
        position: Position,
    ) {
        if !self.is_leader() {
            return;
        }
        let leader_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader");

        let riders_info = &mut leader_info.riders_info;
        riders_info
            .entry(*rider_identifier)
            .or_insert((RiderState::Free, position));

        let rider_state_and_pos = riders_info
            .get(rider_identifier)
            .cloned()
            .expect("Rider state should be present");

        if let RiderState::GoingToPickUpOrder(order) = &rider_state_and_pos.0 {
            debug!(
                "Este rider estaba yendo a buscar una orden, le aviso al restaurante a donde iba"
            );
            self.send_message(
                order.restaurant_identifier,
                PedidosRustMessage::RiderReconnected(RiderReconnected {
                    order: order.clone(),
                }),
            )
        }

        self.send_message(
            *rider_identifier,
            PedidosRustMessage::RiderConnected(RiderConnected {
                leader: self.actor_identifier,
                rider_state: rider_state_and_pos.0,
                position: rider_state_and_pos.1,
            }),
        );
    }

    /// Utilizada para enviarle a todos los restaurantes que este restaurante es el nuevo lider
    fn broadcast_coordinator(&mut self) {
        let coordinator_msg = PedidosRustMessage::Coordinator(Coordinator {
            new_leader: self.actor_identifier,
        });

        let broadcast_msg = Broadcast {
            message: coordinator_msg,
        };

        self.connections.do_send(broadcast_msg);
    }

    /// Inicia un proceso de elección en caso de que aún no se haya iniciado.
    /// Para esto envía un election a todos los restaurantes que tengan un id mayor a este
    /// Luego espera un cierto tiempo y verifica si recibió algun OK (lo que indica que algun restaurante
    /// conectado de ID mayor va a seguir la elección).
    /// En caso de no recibirlo, se proclama como lider.
    fn start_election_if_not_started(&mut self, ctx: &mut Context<Self>) {
        if self.leader_identifier.is_none() {
            // Ya hice esto antes cuando lo pase a none
            return;
        }

        let election_number = self.received_ok_from_election.0;

        self.leader_identifier = None;

        let to_greater = SendMessageToGreaterRestaurants {
            message: PedidosRustMessage::Election(Election {
                restaurant: self.actor_identifier,
            }),
        };

        info!("Enviando ELECTION a todos los restaurants que tengan ID mayor");

        self.connections.do_send(to_greater);

        ctx.run_later(Duration::from_secs(2), move |restaurant, ctx| {
            if restaurant.received_ok_from_election == (election_number, false) {
                info!("Soy el nuevo líder, le aviso a todos los restaurantes");
                restaurant.leader_info = Some(LeaderInfo::default());
                let leader_info = restaurant
                    .leader_info
                    .as_mut()
                    .expect("leader_info just set");

                leader_info.connected_restaurants.insert(restaurant.actor_identifier, restaurant.position);
                // Con esto no proceso mensajes de nuevas conexiones hasta tener un poco de infomacion
                leader_info.recently_elected = true;
                restaurant.leader_identifier = Some(restaurant.actor_identifier);
                restaurant.received_ok_from_election = (election_number + 1, false);
                if let Some((prev_leader, prev_leader_info)) = restaurant.backup_info.take() {
                    info!("Aparte yo era la replica del lider, asi que le voy a guardar esa info por si se reconecta");
                    restaurant
                        .leader_info
                        .as_mut()
                        .expect("I'm leader")
                        .restaurants_orders_info
                        .insert(prev_leader, prev_leader_info);
                }
                restaurant.broadcast_coordinator();
                ctx.run_later(Duration::from_secs(1), |restaurant, ctx| {
                    let leader_info = restaurant
                        .leader_info
                        .as_mut()
                        .expect("leader_info just set");

                    leader_info.recently_elected = false;
                    while let Some(msg) = restaurant.pending_msg_to_leader.pop() {
                        ctx.address().do_send(ReceivedMessage {
                            message: msg
                        });
                    }
                });
            }
        });
    }

    /// Utilizada para actualizar el backup de un restaurante. En caso de no ser el lider, se le
    /// envía un backup update al lider.
    /// Si es el lider y tiene alguna replica, le envía a esta la actualización.
    fn update(&self, order: Order, new_state: OrderState) {
        let update = BackupUpdate { new_state, order };
        if !self.is_leader() {
            if let Some(leader) = self.leader_identifier {
                self.send_message(leader, PedidosRustMessage::BackupUpdate(update));
            }
            // en este caso, cuando haya leader le voy a mandar un backup inicial directamente
        } else if let Some(replica) = self
            .leader_info
            .as_ref()
            .expect("I'm leader")
            .backup_restaurant
        {
            self.send_message(replica, PedidosRustMessage::BackupUpdate(update));
        }
    }

    /// Utilizada por el lider cuando se conecta un nuevo restaurante o algún restaurante establece contacto
    /// Revisa si ya tiene una replica, y en caso de no tenerla, selecciona a este restaurante como replica
    /// enviandole su backup inicial.
    fn check_if_leader_has_backup_and_use_it(&mut self, restaurant: ActorIdentifier) {
        if !self.is_leader() {
            return;
        }
        let leader_info = self.leader_info.as_mut().expect("Already checked");

        if leader_info.backup_restaurant.is_some() {
            return;
        }
        let leader_info = self.leader_info.as_mut().expect("Already checked");
        info!(
            "No tenía replica, aprovecho y {} es mi nueva replica",
            restaurant
        );
        leader_info.backup_restaurant = Some(restaurant);
        self.send_message(
            restaurant,
            PedidosRustMessage::InitialBackup(InitialBackup {
                restaurant: self.actor_identifier,
                position: None,
                info: self.orders_info.clone(),
            }),
        );
    }
    /// Espera que alguno de los riders confirme el reparto. En el caso de no encontrar, reintenta una
    /// sola vez, enviandole al lider que vuelva a buscar repartidor para la orden.
    /// Si al reintentar no encuentra cancela la order.
    /// En el caso de encuentrar repartidor retorna false.
    fn wait_for_rider_confirmation(
        &mut self,
        _ctx: &mut Context<Self>,
        customer: ActorIdentifier,
        already_tried: bool,
    ) -> bool {
        if let Some(order) = self
            .orders_info
            .orders_ready_for_pickup
            .get(&customer)
            .cloned()
        {
            if order.assigned_rider.is_none() {
                if already_tried {
                    info!(
                        "No encontré rider para mandarle la orden a {}, le cancelo y le mando un refund",
                        order.customer_identifier
                    );
                    let cancel = OrderCancelled {
                        reason: CancellationReason::NoRiderAvailable,
                    };
                    self.send_message(
                        order.customer_identifier,
                        PedidosRustMessage::OrderCancelled(cancel),
                    );

                    self.send_message(
                        self.gateway,
                        PedidosRustMessage::RefundPayment(RefundPayment {
                            customer: order.customer_identifier,
                        }),
                    );

                    self.orders_info
                        .orders_ready_for_pickup
                        .remove(&order.customer_identifier);
                    self.update(order, OrderState::Canceled);
                } else {
                    info!(
                        "No encontré rider para mandarle la orden a {}, voy a reintentar una vez mas",
                        order.customer_identifier
                    );
                    let search = SearchRider {
                        order: order.clone(),
                        is_retry: true,
                    };
                    if let Some(leader) = self.leader_identifier {
                        let msg = PedidosRustMessage::SearchRider(search);
                        self.send_message(leader, msg);
                    }
                    // Hay que volver a esperar
                    return true;
                }
            }
        }

        false
    }

    /// Envía un mensaje al lider (si es el lider, a si mismo) indicando que busca un rider para la orden.
    /// Si luego de un tiempo aun no consigió un rider, vuelve a intentar indicando que es un reintento
    /// De esta forma el lider ampliará el radio de busqueda.
    /// Si luego de otro tiempo no se encontró un rider, se cancela la orden haciendole un refund al cliente.
    fn search_rider(&self, ctx: &mut Context<Self>, order: Order) {
        let customer = order.customer_identifier;

        let search = SearchRider {
            order,
            is_retry: false,
        };

        if let Some(leader) = self.leader_identifier {
            self.send_message(leader, PedidosRustMessage::SearchRider(search));

            ctx.run_later(Self::TIME_TO_WAIT_FOR_RIDER, move |restaurant, ctx| {
                if restaurant.wait_for_rider_confirmation(ctx, customer, false) {
                    ctx.run_later(Self::TIME_TO_WAIT_FOR_RIDER, move |restaurant, ctx| {
                        restaurant.wait_for_rider_confirmation(ctx, customer, true);
                    });
                }
            });
        }
    }

    /// Revisa entre las ordenes que ya están listas cuales aún no tienen un rider asignado
    /// Para estas, empieza la busqueda de uno (ver search_rider).
    fn search_rider_for_vacant_orders(&mut self, ctx: &mut Context<Restaurant>) {
        self.orders_info
            .orders_ready_for_pickup
            .iter()
            .for_each(|(_, order)| {
                if let Some(rider) = order.assigned_rider {
                    info!(
                        "- La de {} la tiene que venir a buscar {}",
                        order.customer_identifier, rider
                    );
                } else {
                    info!(
                        "- La de {} no tiene rider todavía, busco alguno",
                        order.customer_identifier
                    );
                    self.search_rider(ctx, order.clone());
                }
            });
    }

    /// Elimina la orden de un cliente de una estructura de información de ordenes
    fn remove_order_from_orders_info(
        info: &mut RestaurantOrdersInfo,
        identifier: &ActorIdentifier,
    ) -> Option<Order> {
        info.orders_in_preparation
            .remove(identifier)
            .or_else(|| info.orders_ready_for_pickup.remove(identifier))
            .or_else(|| info.picked_up_orders.remove(identifier))
    }
}

/// Indica la conexión de un customer/cliente.
/// Si este restaurante es el lider, revisa si el cliente ya tiene algún pedido hecho sin completar,
/// en cuyo caso se lo pasa para que lo siga  esperando. Sino, le envía cuales son los restaurantes
/// cercanos que tiene disponible para pedir.
/// Si no es el lider, el mensaje es reenviado al lider.
impl Handler<NewCustomer> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewCustomer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_id) = self.leader_identifier {
            if self.is_leader() {
                debug!(
                    "Nuevo {} en x: {} e y: {}",
                    msg.identifier, msg.position.0, msg.position.1
                );
                if self
                    .leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .recently_elected
                {
                    debug!(
                        "Recíen fui elegido, espero antes de procesar esto por si tengo un backup tuyo"
                    );
                    self.pending_msg_to_leader
                        .push(PedidosRustMessage::NewCustomer(msg));
                    return;
                }
                self.check_customer_has_an_order(&msg.identifier, &msg.position);
            } else {
                debug!("No soy el líder y me llegó el nuevo customer, lo reenvío al líder");
                self.send_message(
                    leader_id,
                    PedidosRustMessage::NewCustomer(NewCustomer {
                        identifier: msg.identifier,
                        position: msg.position,
                    }),
                );
            }
        } else {
            debug!(
                "No hay un líder electo en este momento, encolo el mensaje para responderle luego"
            );
            self.pending_msg_to_leader
                .push(PedidosRustMessage::NewCustomer(msg));
        }
    }
}

/// Indica la conexión de un restaurante.
/// Si este restaurante es el lider, revisa si el restaurante que quiere conectarse ya estuvo conectado antes
/// en cuyo caso le pasa su backup para que pueda seguir operando. Sino, le avisa que está conectado pero no le envía un backup
/// por lo que empieza de 0.
/// Si no es el lider, el mensaje es reenviado al lider.
impl Handler<NewRestaurant> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewRestaurant, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_identifier) = self.leader_identifier {
            if self.is_leader() {
                debug!(
                    "Nuevo {} en x: {} e y: {}",
                    msg.identifier, msg.restaurant_position.0, msg.restaurant_position.1
                );

                if self
                    .leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .recently_elected
                {
                    debug!(
                        "Recíen fui elegido, espero antes de procesar esto por si tengo un backup tuyo"
                    );
                    self.pending_msg_to_leader
                        .push(PedidosRustMessage::NewRestaurant(msg));
                    return;
                }

                self.check_restaurant_already_connected(&msg.identifier);

                self.leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .connected_restaurants
                    .insert(msg.identifier, msg.restaurant_position);
                self.check_if_leader_has_backup_and_use_it(msg.identifier);
            } else {
                self.send_message(leader_identifier, PedidosRustMessage::NewRestaurant(msg));
            }
        } else {
            debug!(
                "No hay un líder electo en este momento, encolo el mensaje para responderle luego"
            );
            self.pending_msg_to_leader
                .push(PedidosRustMessage::NewRestaurant(msg));
        }
    }
}

///Este mensaje lo eniva un rider cuando quiere conectarse al sistema.
/// Si es el restaurante lider chequea si el rider ya estaba conectado antes(y tenia ordenes en curso).
/// Si no es el lider se lo envía a él para que lo pueda procesar. En el caso de que no haya lider encolo
/// el mensaje para que caundo haya un lider le llegue este mensaje.
impl Handler<NewRider> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: NewRider, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(leader_identifier) = self.leader_identifier {
            if self.is_leader() {
                debug!(
                    "New rider {} en x: {} e y: {}",
                    msg.rider, msg.position.0, msg.position.1
                );
                if self
                    .leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader")
                    .recently_elected
                {
                    debug!(
                        "Recíen fui elegido, espero antes de procesar esto por si tengo un backup tuyo"
                    );
                    self.pending_msg_to_leader
                        .push(PedidosRustMessage::NewRider(msg));
                    return;
                }
                self.check_rider_already_connected(&msg.rider, msg.position);
            } else {
                self.send_message(leader_identifier, PedidosRustMessage::NewRider(msg));
            }
        } else {
            debug!(
                "No hay un líder electo en este momento, encolo el mensaje para responderle luego"
            );
            self.pending_msg_to_leader
                .push(PedidosRustMessage::NewRider(msg));
        }
    }
}
/// El lider me envia este mensaje aceptandome en la app
/// Puedo haberme reconectado, en ese caso recibo la informacion de mis pedidos pendientes y sigo con la preparacion de estos
impl Handler<RestaurantConnected> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RestaurantConnected, ctx: &mut Context<Self>) -> Self::Result {
        info!("Me aceptaron, el líder es {}", msg.leader_identifier);
        self.leader_identifier = Some(msg.leader_identifier);
        self.already_connected = true;
        if let Some(my_orders) = msg.info {
            info!(
                "Ya estuve conectado antes, me mandaron mis datos anteriores por si tenia ordenes"
            );
            self.orders_info = my_orders;

            self.orders_info
                .orders_in_preparation
                .iter()
                .for_each(|(_, order)| {
                    let order_clone = order.clone();
                    info!(
                        "- La de {} la tengo que seguir preparando",
                        order.customer_identifier
                    );
                    ctx.run_later(Self::TIME_TO_PREPARE_ORDER, move |_, ctx| {
                        ctx.address().do_send(OrderReady { order: order_clone })
                    });
                });

            self.search_rider_for_vacant_orders(ctx);
        }
    }
}

/// Recibo un mensaje de un comensal con su pedido
/// Si tengo stock de productos voy a preparar el pedido, si no es cancelado
impl Handler<Order> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Order, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Me llego un pedido de {} que está en: {:?}",
            msg.customer_identifier, msg.customer_position
        );

        let mut rng = rng();
        let out_of_stock = rng.random_bool(Self::OUT_OF_STOCK_PROBABILITY);
        if out_of_stock {
            info!("No me queda stock para prepararle, le aviso que lo cancelo");
            self.send_message(
                msg.customer_identifier,
                PedidosRustMessage::OrderCancelled(OrderCancelled {
                    reason: CancellationReason::OutOfStock,
                }),
            );
            self.send_message(
                self.gateway,
                PedidosRustMessage::RefundPayment(RefundPayment {
                    customer: msg.customer_identifier,
                }),
            );
            return;
        }

        ctx.address().do_send(OrderInPreparation { order: msg });
    }
}

/// Este mensaje es enviado por el restaurante a si mismo cuando acepta una orden
/// Pone la orden en preparación y programa un mensaje para avisarse que está lista en un cierto
/// tiempo. Informa al lider que está empezando a preparar la orden.
impl Handler<OrderInPreparation> for Restaurant {
    type Result = ();

    fn handle(&mut self, msg: OrderInPreparation, _ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Empezando la preparación del pedido de: {}",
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

        self.update(order.clone(), OrderState::PreparingOrder);

        _ctx.run_later(Self::TIME_TO_PREPARE_ORDER, |_, ctx| {
            ctx.address().do_send(OrderReady { order })
        });
    }
}

/// Este mensaje es enviado por el restaurante a sí mismo cuando una orden termina de ser preparada
/// Se informa del avance al lider (o a la replica, en caso de que sea el lider), y se le avisa
/// al lider que necesita un repartidor para enviar la orden.
impl Handler<OrderReady> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: OrderReady, ctx: &mut Self::Context) -> Self::Result {
        info!(
            "Terminé de preparar el pedido de {}",
            msg.order.customer_identifier
        );

        let order = self
            .orders_info
            .orders_in_preparation
            .remove(&msg.order.customer_identifier);

        if order.is_none() {
            info!(
                "Terminé de preparar los tallarines pero el {} ya había esperado mucho y cancelo. Me los como yo.",
                msg.order.customer_identifier
            );
            return;
        }

        let mut order = order.expect("Checked for none");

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

        self.update(order.clone(), OrderState::ReadyOrder);

        self.search_rider(ctx, order);
    }
}

/// El lider me avisa que un rider asignado a una de mis ordenes se reconectó
/// De esta forma no necesito buscar uno nuevo cuando se cumpla el timeout de desconexión
impl Handler<RiderReconnected> for Restaurant {
    type Result = ();

    fn handle(&mut self, msg: RiderReconnected, _ctx: &mut Self::Context) -> Self::Result {
        if let Some(order) = self
            .orders_info
            .orders_ready_for_pickup
            .get_mut(&msg.order.customer_identifier)
        {
            order.assigned_rider = msg.order.assigned_rider;
            debug!("El lider me avisa que el rider que se conectó es el que tenía mi pedido");
        }
    }
}

/// Mensaje recibido por el lider para indicarle que se necesita un repartidor para una orden.
/// Busca entre los riders cercanos en un cierto radio que estén libres y les envía una oferta
/// de trabajo. Si es un reintento de busqueda, el radio se amplía un poco.
impl Handler<SearchRider> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: SearchRider, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader() {
            debug!("No debería haber recibido esto");
            return;
        }

        debug!(
            "Parece que están buscando un rider para: {}",
            msg.order.customer_identifier
        );

        let leader_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader");

        let restaurant_position = msg.order.restaurant_position;
        let max_distance_to_offer = if !msg.is_retry {
            Self::MAX_DISTANCE_TO_OFFER_RIDER
        } else {
            Self::MAX_DISTANCE_TO_OFFER_RIDER_ON_RETRY
        };

        for (rider, state_and_position) in leader_info.riders_info.clone() {
            if state_and_position.0 == RiderState::Free {
                debug!("{} esta libre", rider);
                let position = state_and_position.1;

                let distance = position.distance_to(restaurant_position);
                if distance < max_distance_to_offer {
                    debug!(
                        "Esta bastante cerca, a tan solo {}. Le mando un offer",
                        distance
                    );
                    let offer = DeliveryOffer {
                        order: msg.order.clone(),
                    };
                    self.send_message(rider, PedidosRustMessage::DeliveryOffer(offer))
                } else {
                    debug!("Esta lejísimos, a {}", distance);
                }
            }
        }

        debug!("Enviadas todas las ofertas de laburito");
    }
}

/// Mensaje recibido por un restaurante que le había pedido al lider que busque un rider.
/// Este le informa que el rider (msg.rider) quiere hacer el delivery de la orden.
/// En caso de ser el primero en aceptarla, se lo asigna y se le envía una confirmación con su
/// identificador para avisarle que ganó la oferta.
/// En caso de no ser el primero en aceptarla, se le envía una confirmación con el identificador
/// del primero que la aceptó, para que sepa que el no es el asignado y pueda volver a estar libre
impl Handler<AcceptDelivery> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: AcceptDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        debug!(
            "{} quiere tomar la orden de {}",
            msg.rider, msg.order.customer_identifier
        );
        let for_pickup = self
            .orders_info
            .orders_ready_for_pickup
            .remove(&msg.order.customer_identifier);
        if let Some(mut order_for_pickup) = for_pickup {
            if order_for_pickup.assigned_rider.is_none() {
                info!(
                    "{} es el rider asignado para la orden de {}",
                    msg.rider, msg.order.customer_identifier
                );
                order_for_pickup.assigned_rider = Some(msg.rider);
                self.update(order_for_pickup.clone(), OrderState::ReadyOrder);
            }
            // Con esto resuelvo los dos casos, si no era none, va a ver que él no es el rider asignado
            // si era, va a ser él
            let confirmation = DeliveryConfirmation {
                order: order_for_pickup.clone(),
            };
            self.orders_info
                .orders_ready_for_pickup
                .insert(order_for_pickup.customer_identifier, order_for_pickup);
            self.send_message(
                msg.rider,
                PedidosRustMessage::DeliveryConfirmation(confirmation),
            );
        } else {
            debug!(
                "Ni siquiera la tengo para pickup, capaz ya se la llevo otro o se confundió el tipo, se la doy como vino, con el None"
            );
            let rejected = DeliveryConfirmation {
                order: msg.order.clone(),
            };
            self.send_message(
                msg.rider,
                PedidosRustMessage::DeliveryConfirmation(rejected),
            );
        }
    }
}

/// Enviado por el rider para informar que retira la orden. Si es el restaurante de la orden
/// actualiza su información. El rider también informa de esto al lider por lo que no se hace
/// un backup update.
/// En caso de ser el lider, si la orden es de el, actualiza su información interna e informa
/// a la replica. Si no es una orden de el, actualiza el backup que tiene.
impl Handler<PickupOrder> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: PickupOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if msg.order.restaurant_identifier == self.actor_identifier {
            info!("Ahi se lleva la orden de {}", msg.order.customer_identifier);

            self.orders_info
                .orders_ready_for_pickup
                .remove(&msg.order.customer_identifier);
            self.orders_info
                .picked_up_orders
                .insert(msg.order.customer_identifier, msg.order.clone());
        }

        if self.is_leader() {
            if msg.order.restaurant_identifier == self.actor_identifier {
                // El update para la replica
                self.update(msg.order, OrderState::PickedUpOrder);
            } else {
                let leader_info = self.leader_info.as_mut().expect("I'm leader");
                if let Some(orders) = leader_info
                    .restaurants_orders_info
                    .get_mut(&msg.order.restaurant_identifier)
                {
                    orders
                        .orders_ready_for_pickup
                        .remove(&msg.order.customer_identifier);
                    self.orders_info
                        .picked_up_orders
                        .insert(msg.order.customer_identifier, msg.order.clone());
                }
            }
        }
    }
}

/// Este mensaje es enviado por el customer solicitando cancelar el pedido. Si le llega al restaurante
/// asociada al pedido, elimina este de su lista de pedidos.
/// Si le llega al lider, remueve el pedido de la información de lider, le avisa al restaurante involucrado
/// y le solicita al gateway que le devuelva el pago. Si el rastaurante involucrado es el lider, le envia
/// esta actualización a la replica.
impl Handler<CancelOrder> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: CancelOrder, _ctx: &mut Context<Self>) -> Self::Result {
        debug!(
            "La orden de {} fue cancelada porque: {:?}",
            msg.order.customer_identifier, msg.reason
        );
        if !self.is_leader() {
            Self::remove_order_from_orders_info(
                &mut self.orders_info,
                &msg.order.customer_identifier,
            );
            return;
        }

        if self
            .leader_info
            .as_ref()
            .expect("I'm leader")
            .recently_elected
        {
            debug!(
                "Recíen fui elegido, espero antes de procesar esto para asegurarme de tenerlo en el backup"
            );
            self.pending_msg_to_leader
                .push(PedidosRustMessage::CancelOrder(msg));
            return;
        }

        let customer = msg.order.customer_identifier;
        let reason = msg.reason.clone();

        let orders_info = self
            .leader_info
            .as_mut()
            .expect("Already check that I'm the leader")
            .restaurants_orders_info
            .get_mut(&msg.order.restaurant_identifier);

        let mut deasigned_rider: Option<ActorIdentifier> = None;
        if self.actor_identifier == msg.order.restaurant_identifier {
            debug!(
                "Era mia, asi que simplemente la elimino de mis ordenes y le aviso a mi replica"
            );

            if let Some(order) =
                Self::remove_order_from_orders_info(&mut self.orders_info, &customer)
            {
                deasigned_rider = order.assigned_rider;
            }

            self.update(msg.order, OrderState::Canceled);
        } else {
            if let Some(res_orders) = orders_info {
                if let Some(order) =
                    Self::remove_order_from_orders_info(res_orders, &msg.order.customer_identifier)
                {
                    deasigned_rider = order.assigned_rider;
                }
            }

            debug!(
                "Le aviso de la cancelación a {} que estaba preparando la orden",
                msg.order.restaurant_identifier
            );
            self.send_message(
                msg.order.restaurant_identifier,
                PedidosRustMessage::CancelOrder(msg),
            );
        }

        if let Some(rider_identifier) = deasigned_rider {
            if let Some(rider_status) = self
                .leader_info
                .as_mut()
                .expect("I'm leader")
                .riders_info
                .get_mut(&rider_identifier)
            {
                rider_status.0 = RiderState::Free;
                self.send_message(
                    rider_identifier,
                    PedidosRustMessage::OrderCancelled(OrderCancelled { reason }),
                );
            }
        }

        self.send_message(
            self.gateway,
            PedidosRustMessage::RefundPayment(RefundPayment { customer }),
        );
    }
}

/// Este mensaje es enviado por el rider para el lider para actualizar su estado y posicion.
impl Handler<RiderStatus> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: RiderStatus, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_leader() {
            debug!(
                "{} is now {} at position ({}, {})",
                msg.rider, msg.state, msg.position.0, msg.position.1
            );
            let leader_info = self
                .leader_info
                .as_mut()
                .expect("Already check that I'm the leader");
            leader_info
                .riders_info
                .insert(msg.rider, (msg.state, msg.position));
        }
    }
}

/// Enviado por el rider al restaurante del pedido y restaurante lider, para informar que
/// la orden fue entregada al cliente.
/// Si la recibe el restaurante le pide al gateway que libere el pago.
/// Si la recibe el restaurante involucrado lo elimina de sus ordenes y en el caso de que no haya lider
/// se encarga de enviarle al gateway que libere el pago. Si es el lider le envia esta actualizacion a la replica.
impl Handler<OrderDelivered> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: OrderDelivered, _ctx: &mut Context<Self>) -> Self::Result {
        // Si es el mio, lo saca, sino (por ej si es el lider y no es su orden), no hace nada
        Self::remove_order_from_orders_info(&mut self.orders_info, &msg.order.customer_identifier);

        if self.is_leader() {
            info!(
                "Pido que le liberen el pago por la orden de {} al {}",
                msg.order.customer_identifier, msg.order.restaurant_identifier
            );
            self.send_message(
                self.gateway,
                PedidosRustMessage::ReleasePayment(ReleasePayment {
                    customer: msg.order.customer_identifier,
                }),
            );

            if self.actor_identifier == msg.order.restaurant_identifier {
                // Le aviso a la replica, pero ya con lo de arriba la elimine de ims ordenes
                self.update(msg.order, OrderState::Deleted);
            } else {
                let orders_info = self
                    .leader_info
                    .as_mut()
                    .expect("I'm leader")
                    .restaurants_orders_info
                    .get_mut(&msg.order.restaurant_identifier);
                if let Some(orders) = orders_info {
                    Self::remove_order_from_orders_info(orders, &msg.order.customer_identifier);
                }
            }
        } else if self.leader_info.is_none() {
            info!(
                "La orden de {} llegó correctamente",
                msg.order.customer_identifier
            );
            self.send_message(
                self.gateway,
                PedidosRustMessage::ReleasePayment(ReleasePayment {
                    customer: msg.order.customer_identifier,
                }),
            );
        };
    }
}

/// Enviado por cada ente a la hora de desconectarse de la app.
/// Si se desconecta el lider, comienzo una nueva eleccion de lider,
/// Si soy el lider chequeo si se desconcectó mi restuarante replica. En este caso, elijo un nuevo
/// restaurante como replica.
/// Si se desconectó un rider, en el caso de que este yendo a buscar un pedido se lo des-asigna de tal
/// y espero a que se reconecte un tiempo desterminado. Si no se reconectó se busca otro rider para la orden.
impl Handler<Disconnection> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, ctx: &mut Context<Self>) -> Self::Result {
        debug!("Disconnected actor: {}", msg.disconnected_actor);

        if self.leader_identifier == Some(msg.disconnected_actor) {
            debug!("Se desconecto el líder, voy a iniciar la elección");
            self.start_election_if_not_started(ctx);
        }

        if self.is_leader() && msg.disconnected_actor.actor_type == ActorType::Restaurant {
            let mut new_replica = None;
            {
                let leader_info = self
                    .leader_info
                    .as_mut()
                    .expect("Already check that I'm the leader");

                leader_info
                    .connected_restaurants
                    .remove(&msg.disconnected_actor);
                if leader_info.backup_restaurant == Some(msg.disconnected_actor) {
                    info!("Se desconecto mi replica");
                    if let Some(chosen_replica) = leader_info
                        .connected_restaurants
                        .iter()
                        .filter(|restaurant| *restaurant.0 != self.actor_identifier)
                        .choose(&mut rand::rng())
                    {
                        info!("Ahora mi replica va a ser {}", chosen_replica.0);
                        new_replica = Some(*chosen_replica.0);
                        leader_info.backup_restaurant = new_replica;
                    } else {
                        info!("No hay otra para elegir, asi que esperare a que se conecte alguien");
                        leader_info.backup_restaurant = None;
                    }
                }
            }

            if let Some(new_replica) = new_replica {
                self.send_message(
                    new_replica,
                    PedidosRustMessage::InitialBackup(InitialBackup {
                        restaurant: self.actor_identifier,
                        position: None,
                        info: self.orders_info.clone(),
                    }),
                );
            }
        }

        if msg.disconnected_actor.actor_type == ActorType::Rider {
            let mut order_of_disconnected_rider: Option<Order> = None;
            for order in self.orders_info.orders_ready_for_pickup.values_mut() {
                if order.assigned_rider == Some(msg.disconnected_actor) {
                    order.assigned_rider = None;
                    order_of_disconnected_rider = Some(order.clone());
                    break;
                }
            }

            if let Some(order) = order_of_disconnected_rider {
                ctx.run_later(Duration::from_secs(10), move |restaurant, ctx| {
                    if let Some(order) = restaurant
                        .orders_info
                        .orders_ready_for_pickup
                        .get(&order.customer_identifier)
                    {
                        if order.assigned_rider.is_none() {
                            restaurant.update(order.clone(), OrderState::ReadyOrder);
                            restaurant.search_rider(ctx, order.clone());
                        }
                    };
                });
            }
        }
    }
}

/// Lo reciben los restaurantes cuando un restaurante se proclama como lider
/// Al recibirlo le envían su backup inicial y los mensajes que tenían pendientes como nuevas conexiones
/// Además, buscan los riders para las ordenes que no lo tienen, pues cuando se lo necesitó no había lider
impl Handler<Coordinator> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, ctx: &mut Context<Self>) -> Self::Result {
        if !self.already_connected {
            return;
        }

        info!("Tenemos un nuevo líder, el grande de {}", msg.new_leader);

        self.leader_identifier = Some(msg.new_leader);
        self.received_ok_from_election = (self.received_ok_from_election.0 + 1, false);
        self.send_message(
            msg.new_leader,
            PedidosRustMessage::InitialBackup(InitialBackup {
                restaurant: self.actor_identifier,
                position: Some(self.position),
                info: self.orders_info.clone(),
            }),
        );

        if let Some((prev_leader, prev_leader_backup)) = self.backup_info.take() {
            info!(
                "Yo era la replica del líder anterior ({}), le mando al nuevo líder esa info por si se reconecta",
                prev_leader
            );
            self.send_message(
                msg.new_leader,
                PedidosRustMessage::InitialBackup(InitialBackup {
                    restaurant: prev_leader,
                    position: None,
                    info: prev_leader_backup,
                }),
            );
        }

        ctx.run_later(Duration::from_secs(2), move |restaurant, ctx| {
            // Esto se hace porque el líder necesita tener información de los backups iniciales antes de empezar a aceptar nuevas conexiones
            // Con este tiempo debería ser suficiente para que reciba todos los backups
            debug!("Ahora que el líder esta mas tranquilo, le mando unos mensajes que habían quedado pendientes");
            if let Some(leader) = restaurant.leader_identifier {
                if leader != msg.new_leader {
                    return;
                }
                while let Some(msg) = restaurant.pending_msg_to_leader.pop() {
                    restaurant.send_message(leader, msg);
                }
            }
            restaurant.search_rider_for_vacant_orders(ctx);
        });
    }
}

/// Mensaje de OK enviado por un restaurant al que le enviamos un election y tiene un id mayor
/// indicandonos que el va a seguir con la eleccion.
impl Handler<OkElection> for Restaurant {
    type Result = ();
    fn handle(&mut self, _msg: OkElection, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Recibí un OK, hay alguien con mayor id que yo para ser líder :(");

        self.received_ok_from_election.1 = true;
    }
}

/// Mensaje enviado por un restaurante con ID menor para iniciar una elección. Si este restaurante
/// ya está conectado al sistema, le responde con un OK para indicarle que continúa con la elección.
/// Si hasta ahora no sabía que el lider se había caido, enviará todos los elections correspondientes
/// Si ya lo había hecho, no hace falta repetirlo.
impl Handler<Election> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: Election, ctx: &mut Context<Self>) -> Self::Result {
        if !self.already_connected {
            return;
        }

        debug!("Recibí mensaje election de: {}", msg.restaurant);

        if self.actor_identifier.id > msg.restaurant.id {
            debug!("Soy mas grande, asi que le voy a decir OK, que sigo yo, que no se preocupe");
            self.send_message(
                msg.restaurant,
                PedidosRustMessage::OkElection(OkElection {}),
            );
            self.start_election_if_not_started(ctx);
        }
    }
}

/// Mensaje enviado para iniciar un backup. Cuando finaliza una elección y se informa del nuevo
/// lider, todos los restaurantes se lo envían a este para que pueda partir de esa base para los siguientes updates.
/// Si contiene la posición del restaurante, nos indica también que está abierto y se marca como conectado para
/// darlo como opcion a los clientes, sino, es la replica del lider anterior dandonos su información pero no lo marcamos
/// como conectado.
/// Tambien será recibido por un restaurante no lider cuando sea elegido como la replica del lider.
impl Handler<InitialBackup> for Restaurant {
    type Result = ();
    fn handle(&mut self, msg: InitialBackup, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader() {
            if Some(msg.restaurant) == self.leader_identifier {
                info!("Fui elegido como la réplica del líder, bien ahi");
                self.backup_info = Some((msg.restaurant, msg.info));
            } else {
                warn!(
                    "Me llego un mensaje de backup inicial pero no soy el líder, y tampoco es el líder quien lo manda como para pedirme que sea su réplica"
                )
            }
            return;
        }

        let leader_info = self.leader_info.as_mut().expect("Already checked");

        leader_info
            .restaurants_orders_info
            .insert(msg.restaurant, msg.info);
        if let Some(position) = msg.position {
            if let Vacant(e) = leader_info.connected_restaurants.entry(msg.restaurant) {
                e.insert(position);
            }
            debug!(
                "Recibí el backup inicial de: {}, ahora se que está conectado",
                msg.restaurant
            );
        } else {
            // Es importante acá no marcarlo como conectado
            debug!("Recibí el backup inicial del lider anterior, lo guardo por si se reconecta")
        }

        self.check_if_leader_has_backup_and_use_it(msg.restaurant);
    }
}

/// Mensaje enviado por el gateway para informarnos que un pago fue liberado.
impl Handler<PaymentReleased> for Restaurant {
    type Result = ();

    fn handle(&mut self, msg: PaymentReleased, _ctx: &mut Self::Context) -> Self::Result {
        info!(
            "El gateway me liberó {} pesos por la orden de {}",
            msg.amount, msg.customer
        );
    }
}

/// Mensaje enviado por algun restaurante para que hagamos un update de su backup.
/// Si es el lider, actualiza dentro del backup de todos los restaurantes que tiene.
/// Si es la replica, actualiza dentro del backup del lider que tiene.
impl Handler<BackupUpdate> for Restaurant {
    type Result = ();

    fn handle(&mut self, msg: BackupUpdate, _ctx: &mut Self::Context) -> Self::Result {
        let mut deasigned_rider: Option<ActorIdentifier> = None;
        if self.is_leader() || self.backup_info.is_some() {
            let restaurant_order_info = match self.is_leader() {
                true => self
                    .leader_info
                    .as_mut()
                    .expect("Already checked I'm the leader")
                    .restaurants_orders_info
                    .get_mut(&msg.order.restaurant_identifier)
                    .expect("Leader should have backup for all the restaurants"),
                false => {
                    &mut self
                        .backup_info
                        .as_mut()
                        .expect("Backup info is some checked on condition")
                        .1
                }
            };

            debug!("Me llego un backup update");

            if msg.new_state == OrderState::PreparingOrder {
                restaurant_order_info
                    .orders_in_preparation
                    .insert(msg.order.customer_identifier, msg.order);
            } else if msg.new_state == OrderState::ReadyOrder {
                restaurant_order_info
                    .orders_in_preparation
                    .remove(&msg.order.customer_identifier);

                if let Some(order) = restaurant_order_info
                    .orders_ready_for_pickup
                    .get_mut(&msg.order.customer_identifier)
                {
                    // Hay una actualización del rider, no un cambio de estado
                    if msg.order.assigned_rider.is_none() {
                        deasigned_rider = order.assigned_rider;
                    }
                }

                restaurant_order_info
                    .orders_ready_for_pickup
                    .insert(msg.order.customer_identifier, msg.order);
            } else if msg.new_state == OrderState::PickedUpOrder {
                restaurant_order_info
                    .orders_in_preparation
                    .remove(&msg.order.customer_identifier);
                restaurant_order_info
                    .orders_ready_for_pickup
                    .remove(&msg.order.customer_identifier);
                restaurant_order_info
                    .picked_up_orders
                    .insert(msg.order.customer_identifier, msg.order);
            } else if msg.new_state == OrderState::Canceled || msg.new_state == OrderState::Deleted
            {
                if let Some(order) = Self::remove_order_from_orders_info(
                    restaurant_order_info,
                    &msg.order.customer_identifier,
                ) {
                    deasigned_rider = order.assigned_rider;
                }
            }
        }

        if self.is_leader() {
            if let Some(deasigned) = deasigned_rider {
                if let Some(rider) = self
                    .leader_info
                    .as_mut()
                    .expect("I'm leader")
                    .riders_info
                    .get_mut(&deasigned)
                {
                    rider.0 = RiderState::Free;
                }
            }
        }
    }
}

/// Mensaje enviado por algún TcpSender para avisarnos que nos llego un mensaje o porque sucedio algun otro evento (como conexión o desconexión)
/// Dentro contiene el mensaje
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
            PedidosRustMessage::RiderReconnected(rider_reconnected) => {
                ctx.address().do_send(rider_reconnected)
            }
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection)
            }
            PedidosRustMessage::PaymentReleased(payment_released) => {
                ctx.address().do_send(payment_released)
            }
            PedidosRustMessage::Order(order) => ctx.address().do_send(order),
            PedidosRustMessage::SearchRider(search_rider) => ctx.address().do_send(search_rider),
            PedidosRustMessage::AcceptDelivery(accept_delivery) => {
                ctx.address().do_send(accept_delivery)
            }
            PedidosRustMessage::PickupOrder(pickup_order) => ctx.address().do_send(pickup_order),
            PedidosRustMessage::Election(election) => ctx.address().do_send(election),
            PedidosRustMessage::Coordinator(coordinator) => ctx.address().do_send(coordinator),
            PedidosRustMessage::OkElection(ok_coordinator) => ctx.address().do_send(ok_coordinator),
            PedidosRustMessage::InitialBackup(initial_backup) => {
                ctx.address().do_send(initial_backup)
            }
            PedidosRustMessage::BackupUpdate(backup_update) => ctx.address().do_send(backup_update),
            PedidosRustMessage::CancelOrder(cancel_order) => ctx.address().do_send(cancel_order),
            PedidosRustMessage::OrderDelivered(order_delivered) => {
                ctx.address().do_send(order_delivered)
            }
            _ => warn!("Unexpected message: {:?}", msg.message),
        }
    }
}

impl Actor for Restaurant {
    type Context = Context<Self>;

    /// Inicia el actor restaurante, en caso de que haya logrado contactar a algun restaurante al inicio
    /// le envía el mensaje NewRestaurant para que se le informe luego su información y quien es el lider
    /// Sino, es que no hay otros restaurantes por lo que se proclama lider y empieza a operar.
    fn started(&mut self, _ctx: &mut Self::Context) {
        if let Some(first_restaurant_identifier) = self.first_restaurant_identifier {
            let new_restaurant = NewRestaurant {
                identifier: self.actor_identifier,
                restaurant_position: self.position,
            };

            info!(
                "Le aviso que quiero empezar a trabajar a {}, el primer restaurante al que me pude conectar",
                first_restaurant_identifier
            );
            self.send_message(
                first_restaurant_identifier,
                PedidosRustMessage::NewRestaurant(new_restaurant),
            );
        } else {
            info!(
                "No hay Restaurantes conectados. Me convierto en el líder. Le aviso a todos por si quedo algún rider o customer esperando."
            );
            self.already_connected = true;
            self.leader_info = Some(LeaderInfo::default());
            self.leader_identifier = Some(self.actor_identifier);
            let leader_info = self.leader_info.as_mut().expect("Already checked");

            leader_info
                .connected_restaurants
                .insert(self.actor_identifier, self.position);
            // No hace falta marcarse como recien elegido porque no va a esperar backups antes de aceptar conexiones
            leader_info.recently_elected = false;
            self.broadcast_coordinator();
        }
    }
}
