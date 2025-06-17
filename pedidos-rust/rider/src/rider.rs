use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use common::common_states::OrderState;
use common::pedidos_rust_messages::{Coordinator, OrderCancelled};
use common::{
    actor_identifier::{ActorIdentifier, ActorType},
    common_states::RiderState,
    config::{Config, Position},
    messages::{ReceivedMessage, SendMessageToActor},
    pedidos_rust_messages::{
        AcceptDelivery, DeliveryConfirmation, DeliveryOffer, Disconnection, NewRider,
        OrderDelivered, PedidosRustMessage, PickupOrder, RiderConnected, RiderStatus,
    },
    tcp_connections::TcpConnections,
};
use log::{debug, error, info, warn};
use rand::Rng;
use std::time::Duration;
use std::{env, io};

pub(crate) struct Rider {
    identifier: ActorIdentifier,
    initial_position: Position,
    position: Position,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    leader: Option<ActorIdentifier>,
    current_state: RiderState,
}

impl Rider {
    const OFFER_ACCEPTANCE_RATE: f64 = 0.9;
    const TIME_TO_WAIT_CONFIRMATION: Duration = Duration::from_secs(2);
    const TIME_TO_MOVE_A_BLOCK: Duration = Duration::from_secs(1);

    pub async fn new(id: usize, config: Config) -> Result<Addr<Rider>, String> {
        let identifier = ActorIdentifier::new(id, ActorType::Rider);
        let actor_info = config
            .get_info_for(&identifier)
            .ok_or("Actor info not found in config")?;

        let mut connections = TcpConnections::new(identifier, config)
            .await
            .map_err(|_| "Id already in use".to_string())?;

        let first_restaurant_identifier = connections
            .connect_to_restaurant()
            .await
            .ok_or_else(|| "No restaurants available".to_string())?;

        let my_addr = Rider::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                identifier,
                initial_position: actor_info.position,
                position: actor_info.position,
                first_restaurant_identifier,
                connections: connections.start(),
                leader: None,
                current_state: RiderState::Free,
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

    fn send_to_leader(&mut self, msg: PedidosRustMessage) {
        if let Some(leader) = self.leader {
            self.send_message(leader, msg);
        }
    }

    fn update_status(&mut self) {
        self.send_to_leader(PedidosRustMessage::RiderStatus(RiderStatus {
            rider: self.identifier,
            state: self.current_state.clone(),
            position: self.position,
        }));
    }

    fn get_accept_from_stdin() -> Option<bool> {
        let mut input_string = String::new();
        info!("Desea aceptar esta oferta? y/n");
        if io::stdin().read_line(&mut input_string).is_err() {
            warn!("Error leyendo stdin, eligiendo aleatoriamente");
            return None;
        }

        let accept_input = input_string.trim();

        if accept_input == "y" {
            Some(true)
        } else if accept_input == "n" {
            Some(false)
        } else {
            warn!("Entrada invalida, eligiendo aleatoriamente");
            None
        }
    }
}

impl Actor for Rider {
    type Context = Context<Self>;

    /// Inicia el actor de rider, enviando un mensaje de new rider al primer restaurante al
    /// que logró conectarse, para ser luego contactado por el lider.
    fn started(&mut self, _ctx: &mut Context<Self>) {
        let new_rider = NewRider {
            rider: self.identifier,
            position: self.position,
        };

        self.send_message(
            self.first_restaurant_identifier,
            PedidosRustMessage::NewRider(new_rider),
        );
    }
}

/// El restaurante lider me envia este mensaje aceptandome en la app
/// Si ya estaba conectado previamente(y me reconecto), me envian la información que tenian sobre mí.
/// Según el estado que tenga voy a seguir con el pedido o esperar por nuevas ofertas
impl Handler<RiderConnected> for Rider {
    type Result = ();
    fn handle(&mut self, msg: RiderConnected, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Ahí me aceptó el restaurante, el lider es: {}, y me llega la información que tenían sobre mi. Estoy {} en {:?}",
            msg.leader, msg.rider_state, msg.position
        );
        self.leader = Some(msg.leader);
        self.current_state = msg.rider_state;
        self.position = msg.position;
        if self.current_state != RiderState::Free || self.position != self.initial_position {
            ctx.address().do_send(GoToTarget {});
        }
    }
}
/// Un restaurante me envia una oferta para reparto, si estoy libre puedo querer aceptar la misma, entonces en caso de aceptar la oferte le envio mi intención al restaurante.
/// Luego espero un tiempo en recibir la confirmación del restaurante, si no me llega me libero y sigo esperando otra oferta
impl Handler<DeliveryOffer> for Rider {
    type Result = ();
    fn handle(&mut self, msg: DeliveryOffer, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Recibí una oferta de reparto del restaurant {} para el customer {}",
            msg.order.restaurant_identifier, msg.order.customer_identifier
        );

        if self.current_state == RiderState::Free {
            let mut rng = rand::rng();

            let ask_for_input = env::var("INPUT").is_ok();
            let mut accept: Option<bool> = None;
            if ask_for_input {
                accept = Self::get_accept_from_stdin()
            }

            if accept.is_none() {
                accept = Some(rng.random_bool(Self::OFFER_ACCEPTANCE_RATE));
            }

            if accept.expect("Setted random if none") {
                info!("Quiero aceptar esta oferta, voy a esperar la confirmación");

                self.current_state = RiderState::WaitingConfirmation(msg.order.clone());
                let customer = msg.order.customer_identifier;
                self.send_message(
                    msg.order.restaurant_identifier,
                    PedidosRustMessage::AcceptDelivery(AcceptDelivery {
                        rider: self.identifier,
                        order: msg.order,
                    }),
                );

                ctx.run_later(Self::TIME_TO_WAIT_CONFIRMATION,  move |rider, _ctx| {
                    if let RiderState::WaitingConfirmation(order) = &rider.current_state {
                        if order.customer_identifier == customer {
                            info!("Espere bastante por una confirmación pero nunca llego, vuelvo a estar libre");
                            rider.current_state = RiderState::Free;
                            rider.update_status();
                        }
                    }
                });
            } else {
                info!("Estoy cansado de pedalear, que se maneje otro");
            }
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
struct GoToTarget {}

#[derive(Message)]
#[rtype(result = "()")]
struct ArrivedToTarget {}

/// Este mensaje se recibe desde el mismo repartidor, según el estado actual va a moverse hacia la posición destino, por cada movimiento se avisa mi estado al restaurant líder
/// Con el estado GoingToPickUpOrder voy a ir hacia el restaurante
/// Con el estado DeliveringOrderToCustomer voy a ir hacia el destino del customer
/// Si estoy libre voy a volver a mi posición de inicio
/// Cuando llego al destino me envío un mensaje ArrivedToTarget
impl Handler<GoToTarget> for Rider {
    type Result = ();
    fn handle(&mut self, _msg: GoToTarget, ctx: &mut Context<Self>) -> Self::Result {
        let target = match &self.current_state {
            RiderState::GoingToPickUpOrder(order) => Some(order.restaurant_position),
            RiderState::DeliveringOrderToCustomer(order) => Some(order.customer_position),
            RiderState::Free => Some(self.initial_position),
            _ => None,
        };

        if target.is_none() {
            return;
        }

        let target = target.expect("Already checked");

        if self.position.0 < target.0 {
            self.position.0 += 1;
        } else if self.position.0 > target.0 {
            self.position.0 -= 1;
        } else if self.position.1 < target.1 {
            self.position.1 += 1;
        } else if self.position.1 > target.1 {
            self.position.1 -= 1;
        }

        self.update_status();

        if self.current_state != RiderState::Free && target == self.position {
            ctx.address().do_send(ArrivedToTarget {});
        }

        if self.position != target {
            debug!("Estoy en {:?}", self.position);
            ctx.run_later(Self::TIME_TO_MOVE_A_BLOCK, |_, ctx| {
                ctx.address().do_send(GoToTarget {});
            });
        }
    }
}

/// Se recibe este mensaje desde el mismo repartidor, informando que se llegó al destino.
/// Según el estado actual se va a notificar a quien corresponda que está en destino.
/// En GoingToPickUpOrder se envía un mensaje al restaurante y al customer que se retiró el pedido.
/// En DeliveringOrderToCustomer se envía un mensaje al restaurante y al customer que se entregó el pedido, y envío al líder que estoy libre para seguir recibiendo pedidos
impl Handler<ArrivedToTarget> for Rider {
    type Result = ();
    fn handle(&mut self, _msg: ArrivedToTarget, ctx: &mut Context<Self>) -> Self::Result {
        match self.current_state.clone() {
            RiderState::GoingToPickUpOrder(mut order) => {
                order.state = OrderState::PickedUpOrder;
                self.send_message(
                    order.restaurant_identifier,
                    PedidosRustMessage::PickupOrder(PickupOrder {
                        order: order.clone(),
                    }),
                );
                info!("Ya retiré el pedido, lo voy a entregar");
                info!(
                    "Pedaleando desde {:?} hacia {:?}",
                    self.position, order.customer_position
                );
                self.send_message(
                    order.customer_identifier,
                    PedidosRustMessage::PickupOrder(PickupOrder {
                        order: order.clone(),
                    }),
                );

                if let Some(leader) = self.leader {
                    if leader != order.restaurant_identifier {
                        self.send_message(
                            leader,
                            PedidosRustMessage::PickupOrder(PickupOrder {
                                order: order.clone(),
                            }),
                        );
                    }
                }

                self.current_state = RiderState::DeliveringOrderToCustomer(order);
                self.update_status();
                ctx.address().do_send(GoToTarget {});
            }
            RiderState::DeliveringOrderToCustomer(order) => {
                info!("Pedido entregado al cliente, ahora estoy libre para seguir laburando");
                info!(
                    "Pedaleando desde {:?} hacia {:?} que es mi base",
                    self.position, self.initial_position
                );
                self.send_message(
                    order.customer_identifier,
                    PedidosRustMessage::OrderDelivered(OrderDelivered {
                        order: order.clone(),
                    }),
                );

                // Notificamos que entregamos el pedido
                self.send_message(
                    order.restaurant_identifier,
                    PedidosRustMessage::OrderDelivered(OrderDelivered {
                        order: order.clone(),
                    }),
                );

                if let Some(leader) = self.leader {
                    if leader != order.restaurant_identifier {
                        self.send_message(
                            leader,
                            PedidosRustMessage::OrderDelivered(OrderDelivered {
                                order: order.clone(),
                            }),
                        );
                    }
                }

                self.current_state = RiderState::Free;
                self.update_status();

                ctx.address().do_send(GoToTarget {});
            }
            _ => {
                error!("No debería estar aca, llegue al target pero no tenia target")
            }
        }
    }
}

/// El restaurant me envia una confirmacion de reparto, puede ser que se me asigno o no.
/// En caso que me la confirmen a mi voy a ir a buscarla, si no me quedo libre esperando por otra oferta
impl Handler<DeliveryConfirmation> for Rider {
    type Result = ();

    fn handle(&mut self, msg: DeliveryConfirmation, ctx: &mut Context<Self>) -> Self::Result {
        debug!("Llego una confirmación de reparto");
        if let RiderState::WaitingConfirmation(order) = &self.current_state {
            if order.customer_identifier != msg.order.customer_identifier {
                warn!("No estaba esperando confirmación de esta orden")
            }

            if Some(self.identifier) == msg.order.assigned_rider {
                info!("Me confirmaron el reparto a mi, yendo a buscarlo. Arranca la pedaleada.");
                info!(
                    "Pedaleando desde {:?} hacia el restaurante en {:?}",
                    self.position, msg.order.restaurant_position
                );

                self.current_state = RiderState::GoingToPickUpOrder(msg.order.clone());
                ctx.address().do_send(GoToTarget {});
            } else {
                info!("Se la asignaron a otro :(, vuelvo a estar libre");
                self.current_state = RiderState::Free;
            }
        }
    }
}
/// Alguien se desconectó
impl Handler<Disconnection> for Rider {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        if self.leader == Some(msg.disconnected_actor) {
            info!("Se desconectó el líder");
            self.leader = None;
        }
    }
}

/// Recibo un mensaje de un nuevo líder elegido, y le aviso de mi estado actual
impl Handler<Coordinator> for Rider {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "{} es el nuevo líder. Le aviso de una a donde estoy y que estoy haciendo",
            msg.new_leader
        );
        self.leader = Some(msg.new_leader);
        self.update_status();
    }
}

/// Lo recibe cuando la orden a la que estaba asignado es cancelada (por ej, el cliente se canso de esperar)
impl Handler<OrderCancelled> for Rider {
    type Result = ();
    fn handle(&mut self, _msg: OrderCancelled, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Cancelaron la orden que estaba entregando, vuelvo a estar libre");
        self.current_state = RiderState::Free;
        self.update_status();
    }
}

impl Handler<ReceivedMessage> for Rider {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::RiderConnected(rider_connected) => {
                ctx.address().do_send(rider_connected)
            }
            PedidosRustMessage::DeliveryOffer(delivery_offer) => {
                ctx.address().do_send(delivery_offer)
            }
            PedidosRustMessage::DeliveryConfirmation(delivery_confirmation) => {
                ctx.address().do_send(delivery_confirmation)
            }
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection)
            }
            PedidosRustMessage::OrderCancelled(cancelled) => ctx.address().do_send(cancelled),
            PedidosRustMessage::Coordinator(coordinator) => ctx.address().do_send(coordinator),
            _ => warn!("Unexpected message: {:?}", msg.message),
        }
    }
}
