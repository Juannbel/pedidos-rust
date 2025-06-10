use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use actix_async_handler::async_handler;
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
use rand::Rng;
use std::time::Duration;
use actix::Running::Stop;
use tokio::time::sleep;
use common::pedidos_rust_messages::Coordinator;

pub(crate) struct Rider {
    identifier: ActorIdentifier,
    position: Position,
    first_restaurant_identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    leader: Option<ActorIdentifier>,
    current_state: RiderState,
}

impl Rider {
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
                position: actor_info.position,
                first_restaurant_identifier,
                connections: connections.start(),
                leader: None,
                current_state: RiderState::Free(actor_info.position),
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

//    async fn move_to_position(&mut self, target: Position) {
//        println!("Moviendome desde {:?} hacia {:?}", self.position, target);
//
//        while self.position != target {
//            // Simulamos movimiento
//            if self.position.0 < target.0 {
//                self.position.0 += 1;
//            } else if self.position.0 > target.0 {
//                self.position.0 -= 1;
//            }
//
//            if self.position.1 < target.1 {
//                self.position.1 += 1;
//            } else if self.position.1 > target.1 {
//                self.position.1 -= 1;
//            }
//
//            self.update_status();
//            sleep(Duration::from_millis(500)).await;
//        }
//    }
}

impl Actor for Rider {
    type Context = Context<Self>;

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

impl Handler<RiderConnected> for Rider {
    type Result = ();
    fn handle(&mut self, msg: RiderConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Rider conectado, me llega la informacion que tenian sobre mi");
        // En caso de que el repartidor estuviera conectado anteriormente, esta estructura contiene su ultima ubicacion y estado
        // Si no, contiene la ubicacion del primer mensaje y 'Libre'
        self.leader = Some(msg.leader);
        // TODO self.position = ? // La posicion esta en current state, pero para obtenerla es horrible
        self.current_state = msg.rider_state;
        // TODO Si el estado actual no es FREE (puede llegar a ser por reconectarse), seguir con la logica de el estado que realmente recibe
    }
}

impl Handler<DeliveryOffer> for Rider {
    type Result = ();
    fn handle(&mut self, msg: DeliveryOffer, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "Recibi una oferta de reparto del restaurant {} para el customer {}",
            msg.order.restaurant_identifier, msg.order.customer_identifier
        );

        if let RiderState::Free(_) = self.current_state {
            let mut rng = rand::rng();
            let accept = rng.random_bool(0.9);

            if accept {
                println!("Quiero aceptar esta oferta, voy a esperar la confirmacion");

                self.current_state = RiderState::WaitingConfirmation(msg.order.clone());
                self.send_message(
                    msg.order.restaurant_identifier,
                    PedidosRustMessage::AcceptDelivery(AcceptDelivery {
                        rider: self.identifier,
                        order: msg.order,
                    }),
                );

                // TODO: Cuanto tiempo espero la confirmacion?
                // se puede caer la confimacion del pedido o la espero siempre?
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

impl Handler<GoToTarget> for Rider {
    type Result = ();
    fn handle(&mut self, _msg: GoToTarget, _ctx: &mut Context<Self>) -> Self::Result {
        let target = match &self.current_state {
            RiderState::GoingToPickUpOrder(order) => Some(order.restaurant_position),
            RiderState::DeliveringOrderToDiner(order) => Some(order.customer_position),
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
        }

        if self.position.1 < target.1 {
            self.position.1 += 1;
        } else if self.position.1 > target.1 {
            self.position.1 -= 1;
        }

        println!("Moviendome desde {:?} hacia {:?}", self.position, target);

        if target == self.position {
            _ctx.address().do_send(ArrivedToTarget {});
            self.update_status();
            return;
        }


        self.update_status();

        _ctx.run_later(Duration::from_millis(500), |rider, ctx| {
            ctx.address().do_send(GoToTarget{});
        });
    }
}

impl Handler<ArrivedToTarget> for Rider {
    type Result = ();
    fn handle(&mut self, msg: ArrivedToTarget, _ctx: &mut Context<Self>) -> Self::Result {
        match self.current_state.clone() {
            RiderState::GoingToPickUpOrder(order) => {
                self.send_message(
                    order.restaurant_identifier,
                    PedidosRustMessage::PickupOrder(PickupOrder {
                        order: order.clone()
                    }),
                );
                self.current_state = RiderState::DeliveringOrderToDiner(order);
                self.update_status();
                println!("Ya retire el pedido, lo voy a entregar");
                _ctx.address().do_send(GoToTarget {});
            }
            RiderState::DeliveringOrderToDiner(order) => {
                self.send_message(
                    order.customer_identifier,
                    PedidosRustMessage::OrderDelivered(OrderDelivered {
                        order: order.clone()
                    }),
                );
                // TODO CLIENTE CAIDO: No voy a poder entregar el pedido. Espero un cierto tiempo sino:
                // 1. Informar que debe de eliminarse el pedido (el cliente no volvio)
                 // 2. el lider me avisa que el cliente se reconecto y le puedo entregar el pedido

                // Notificamos que entregamos el pedido
                self.send_message(
                    order.restaurant_identifier,
                    PedidosRustMessage::OrderDelivered(OrderDelivered {
                        order: order.clone(),
                    }),
                );
                println!("Pedido entregado al cliente");
                
                self.current_state = RiderState::Free(self.position);
                self.update_status();
                
                println!("Ahora estoy libre para seguir laburando");
            }
            _ => {
                println!("En principio no deberia estar aca, llegue al target pero no tenia target")
            }
        }
    }
}


impl Handler<DeliveryConfirmation> for Rider {
    type Result = ();
    // TODO ver lo de async, y separar la logica de cada paso (retirar y entregar).
    fn handle(&mut self, msg: DeliveryConfirmation, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Llego una confirmacion de reparto");
        // OJO aca qu eel delivery confirmation trae la orden nueva pero hay que ver si le toco a este o no
        if let RiderState::WaitingConfirmation(order) = &self.current_state {
            if order.customer_identifier != msg.order.customer_identifier {
                // TODO, ver esto se puede comparar completo aunque alcanzaria con el customer creo
                println!("No estaba esperando confirmacion de esta orden")
            }

            if Some(self.identifier) == msg.order.assigned_rider {
                println!("Me confirmaron el reparto a mi, yendo a buscarlo");

                self.current_state = RiderState::GoingToPickUpOrder(msg.order.clone());
                _ctx.address().do_send(GoToTarget {});
            } else {
                println!("Se la asignaron a otro :(, vuelvo a estar libre");
                self.current_state = RiderState::Free(self.position);
            }

            // Simulamos ir al restaurante
        //        self.move_to_position(msg.order.restaurant_position); //TODO: async
//
        //        // Notificamos al restaurante que retiramos el pedido
        //        self.send_message(
        //            msg.order.restaurant_identifier,
        //            PedidosRustMessage::PickupOrder(PickupOrder {
        //                order: msg.order.clone(),
        //            }),
        //        );
        //        // TODO RESTAURANTE CAIDO, espero un tiempo, en caso de reconexion tengo que ser contactado por este restaurante.
        //        // 1. Si no no vuelve luego del tiempo paso a estar libre y le aviso al comensal que no se pudo retirar el pedido
//
        //        self.current_state = RiderState::DeliveringOrderToDiner(msg.order.clone());
        //        println!("Ya retire el pedido, voy a entregarlo");
        //        self.update_status();
//
                // Notificamos al cliente que retiramos el pedido
       //         self.send_message(
       //             msg.order.customer_identifier,
       //             PedidosRustMessage::PickupOrder(PickupOrder {
       //                 order: msg.order.clone(),
       //             }),
       //         );
       //         // TODO CLIENTE CAIDO: puedo llegar a darme cuenta que el cliente esta CAIDO, tengo que esperar un tiempo
       //         // 1. si el lider no em comunico que el cliente se reconecto, aviso al restaurante que lo elimine y paso a estar libre
       //         // 2. el lider me avisa que el cliente esta disponible y le puedo avisar del retiro y seguir con el delivery
//
       //         // Simulamos ir al cliente
       //         self.move_to_position(msg.order.customer_position); //TODO: async

       //       self.send_message(
       //           msg.order.customer_identifier,
       //           PedidosRustMessage::OrderDelivered(OrderDelivered {
       //               order: msg.order.clone(),
       //           }),
       //       );
       //       // TODO CLIENTE CAIDO: No voy a poder entregar el pedido. Espero un cierto tiempo sino:
       //       // 1. Informar que debe de eliminarse el pedido (el cliente no volvio)
       //       // 2. el lider me avisa que el cliente se reconecto y le puedo entregar el pedido

       //       // Notificamos que entregamos el pedido
       //       self.send_message(
       //           msg.order.restaurant_identifier,
       //           PedidosRustMessage::OrderDelivered(OrderDelivered {
       //               order: msg.order.clone(),
       //           }),
       //       );
       //       // TODO RESTAURANT CAIDO
       //       // 1. En este caso aviso al lider que se completo el pedido.

       //       println!("Pedido entregado, ahora estoy libre");

       //       self.current_state = RiderState::Free(self.position);
       //       // Notifico al lider que estoy libre
       //       self.update_status();
       //   }
        }
    }
}

impl Handler<Disconnection> for Rider {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        if self.leader == Some(msg.disconnected_actor) {
            println!("Justo era el lider");
            self.leader = None;
        }
    }
}

impl Handler<Coordinator> for Rider {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        println!("{} es el nuevo lider. Le aviso de una a donde estoy y que estoy haciendo", msg.new_leader);
        self.leader = Some(msg.new_leader);
        // le mando rapidamente mi estado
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
            PedidosRustMessage::Coordinator(coordinator) => {
                ctx.address().do_send(coordinator)
            }
            _ => println!("Unexpected message: {:?}", msg.message),
        }
    }
}
