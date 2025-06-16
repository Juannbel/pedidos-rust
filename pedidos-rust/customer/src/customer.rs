use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::common_states::OrderState;
use common::config::{Config, Position};
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    AvailableRestaurants, CancelOrder, CancellationReason, Coordinator, CustomerConnected,
    Disconnection, NewCustomer, Order, OrderCancelled, OrderDelivered, OrderInPreparation,
    OrderReady, PaymentAuthorization, PaymentAuthorizationResponse, PaymentRefunded,
    PedidosRustMessage, PickupOrder,
};
use common::tcp_connections::TcpConnections;
use log::{debug, info, warn};
use rand::Rng;
use rand::prelude::ThreadRng;
use std::time::Duration;
use std::{env, io};

pub(crate) struct Customer {
    /// Identificador del customer
    identifier: ActorIdentifier,
    /// Identificador del primer restaurante al que se pudo conectar
    first_restaurant_identifier: ActorIdentifier,
    /// Direccion del actor de TcpConnections encargado de manejar la comunicación
    connections: Addr<TcpConnections>,
    /// Posición del customer
    position: Position,
    /// Lider actual, None si no hay lider.
    leader: Option<ActorIdentifier>,
    /// Orden actual del customer, None si todavía no tiene ninguna
    order: Option<Order>,
    /// Mensajes pendientes de envío al lider, para cuando no hay uno.
    pending_messages_to_leader: Vec<PedidosRustMessage>,
}

impl Customer {
    /// Maximo tiempo que espera un customer sin recibir actualizaciones antes de cancelar la orden
    const MAX_TIME_TO_WAIT_FOR_UPDATE: Duration = Duration::from_secs(30);

    /// Dado un id y una configuración crea e inicia un actor de customer.
    /// Verifica que haya algun restaurante conectado y que el id no haya sido utilizado ya.
    /// Si pasa alguna de esas cosas, devuelve un error sin haber iniciado el actor
    /// Sino, devuelve la dirección del actor.
    pub async fn new(id: usize, config: Config) -> Result<Addr<Customer>, String> {
        let identifier = ActorIdentifier::new(id, ActorType::Customer);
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

        let my_addr = Customer::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                identifier,
                first_restaurant_identifier,
                connections: connections.start(),
                position: actor_info.position,
                leader: None,
                order: None,
                pending_messages_to_leader: Vec::new(),
            }
        });

        Ok(my_addr)
    }

    /// Utilizada para enviarle un mensaje a otro actor, se lo encarga a tcp connections.
    fn send_message(&mut self, to_actor: ActorIdentifier, msg: PedidosRustMessage) {
        self.connections.do_send(SendMessageToActor {
            actor_identifier: to_actor,
            message: msg,
        })
    }

    /// Utilizada para enviar un mensaje al lider, de no haber uno, lo encola para enviarlo cuando haya.
    fn send_to_leader(&mut self, msg: PedidosRustMessage) {
        if let Some(leader) = self.leader {
            self.send_message(leader, msg);
        } else {
            self.pending_messages_to_leader.push(msg);
        }
    }

    /// Utilizada para verificar que luego de un tiempo la orden avance, si no lo hace
    /// cancela la orden por estar cansado de esperar, informando al lider. Y queda esperando un refund.
    fn wait_for_update(ctx: &mut Context<Customer>, state: OrderState) {
        ctx.run_later(Self::MAX_TIME_TO_WAIT_FOR_UPDATE, move |customer, _| {
            if let Some(order) = &customer.order {
                if order.state == state {
                    info!("Ya esperé mucho y no hubo ningun avance, le aviso al restaurante al líder que quiero cancelar y espero mi refund");
                    let cancel = CancelOrder {
                        order: order.clone(),
                        reason: CancellationReason::WaitedTooLong
                    };

                    customer.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
                }
            }
        });
    }

    /// Elige un restaurante donde pedir dentro de los disponibles. Puede hacerlo a través de un input
    /// O de forma aleatoria en caso de ser indicado a través de una variable de entorno (INPUT)
    fn choose_restaurant_to_order(
        msg: &AvailableRestaurants,
    ) -> (ThreadRng, &(ActorIdentifier, Position)) {
        info!("Podría pedir en cualquiera de estos restaurantes:",);

        for (i, (restaurant_identifier, position)) in msg.restaurants.iter().enumerate() {
            info!(
                "({}) - {} que queda en {:?}",
                i, restaurant_identifier, position
            );
        }

        let mut rng = rand::rng();

        let ask_for_input = env::var("INPUT").is_ok();
        let mut index: Option<usize> = None;
        if ask_for_input {
            index = Self::get_index_from_stdin(msg.restaurants.len());
        }

        if index.is_none() {
            index = Some(rng.random_range(0..msg.restaurants.len()));
        }

        let selected_restaurant = &msg.restaurants[index.expect("Setted if None")];
        (rng, selected_restaurant)
    }

    fn get_index_from_stdin(limit: usize) -> Option<usize> {
        let mut input_string = String::new();
        info!("Seleccione algun restaurante (ingresar indice):");
        if io::stdin().read_line(&mut input_string).is_err() {
            warn!("Error al leer la entrada, eligiendo random");
            return None;
        }

        let chosen: Result<usize, _> = input_string.trim().parse();

        if let Ok(chosen_index) = chosen {
            if chosen_index < limit {
                return Some(chosen_index);
            }
        }

        warn!("Opcion invalida, eligiendo aleatoriamente");
        None
    }
}

impl Actor for Customer {
    type Context = Context<Self>;

    /// Inicia el actor de customer, enviando un mensaje de new customer al primer restaurante al
    /// que logró conectarse, para ser luego contactado por el lider.
    fn started(&mut self, _ctx: &mut Context<Self>) {
        let new_customer = NewCustomer {
            identifier: self.identifier,
            position: self.position,
        };

        self.send_message(
            self.first_restaurant_identifier,
            PedidosRustMessage::NewCustomer(new_customer),
        )
    }
}

/// Este mensaje es enviado por el restaurante líder con los restaurantes disponibles.
/// Si hay restaurantes disponibles, selecciona uno, crea una orden y solicita autorización de pago al Gateway.
/// Si no hay restaurantes, se va.
impl Handler<AvailableRestaurants> for Customer {
    type Result = ();
    fn handle(&mut self, msg: AvailableRestaurants, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que el líder es {}", msg.leader);

        self.leader = Some(msg.leader);
        if msg.restaurants.is_empty() {
            info!(
                "No hay restaurantes para pedir, se ve que estoy lejos de todo, la peor, ojala lleguen a mi ciudad"
            );
            std::process::exit(0);
        }

        let (mut rng, selected_restaurant) = Self::choose_restaurant_to_order(&msg);

        let amount: usize = rng.random_range(5000..50000);
        info!(
            "Me convenció el {}. Pido por {} pesos",
            selected_restaurant.0, amount
        );
        let order = Order {
            restaurant_identifier: selected_restaurant.0,
            customer_identifier: self.identifier,
            customer_position: self.position,
            total_amount: amount,
            restaurant_position: selected_restaurant.1,
            assigned_rider: None,
            state: OrderState::PendingPayment,
        };

        self.order = Some(order.clone());

        let authorization = PaymentAuthorization {
            customer: self.identifier,
            restaurant: selected_restaurant.0,
            monto: amount,
            datos_tarjeta: "".to_string(),
        };

        self.send_message(
            ActorIdentifier::new(0, ActorType::Gateway),
            PedidosRustMessage::PaymentAuthorization(authorization),
        );
    }
}

/// Este mensaje es enviado por el restautante lider en el caso de que me estoy reconectando y recibo información de mi orden previa.
/// Actualizo el estado interno con la orden y el nuevo líder.
/// Luego, espero un tiempo para verificar si la orden progresa, si no me voy.
impl Handler<CustomerConnected> for Customer {
    type Result = ();
    fn handle(&mut self, msg: CustomerConnected, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "El líder es {} y me avisa que ya tenía una orden puesta en {} por {} pesos",
            msg.leader, msg.order.restaurant_identifier, msg.order.total_amount
        );
        let order_state = msg.order.state.clone();
        self.order = Some(msg.order);
        self.leader = Some(msg.leader);

        Self::wait_for_update(ctx, order_state);
    }
}

/// Enviado por cada ente a la hora de desconectarse de la app.
/// Si el que se desconectó era el restaurant donde había realizado mi pedido,
/// le voy a avisar al líder que cancelo la orden y voy a esperar una devolución del pago.
impl Handler<Disconnection> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        if self.leader == Some(msg.disconnected_actor) {
            debug!("Se desconectó el líder, espero que me avisen cuando haya uno nuevo");
            self.leader = None;
        }

        if let Some(order) = &self.order {
            if order.state == OrderState::PendingOrderConfirmation
                && order.restaurant_identifier == msg.disconnected_actor
            {
                info!(
                    "Se desconectó el restaurante donde pedí sin confirmarme la orden. Le aviso al líder que cancelo y espero un refund"
                );
                let cancel = CancelOrder {
                    order: order.clone(),
                    reason: CancellationReason::RestaurantUnavailable,
                };

                self.send_to_leader(PedidosRustMessage::CancelOrder(cancel));
            }
        }
    }
}

/// Este mensaje es enviado por el restaurant donde realice el pedido y me envía que ya está preparando mi orden
/// Voy a actualizar mi estado interno y luego voy a esperar un tiempo,
/// si no se actualizó el estado del pedido, lo voy a cancelar y a esperar una devolución del pago
impl Handler<OrderInPreparation> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderInPreparation, ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que ya están preparando mi orden");
        if let Some(order) = &mut self.order {
            order.state = OrderState::PreparingOrder;
        }

        Self::wait_for_update(ctx, OrderState::PreparingOrder);
    }
}

/// Este mensaje es enviado por el restaurante y me informa que la orden está lista para ser retirada.
/// Actualiza el estado de la orden y luego voy a esperar un tiempo,
/// si no se actualizó el estado del pedido, lo voy a cancelar y a esperar una devolución del pago
impl Handler<OrderReady> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderReady, ctx: &mut Context<Self>) -> Self::Result {
        info!("Me avisan que ya esta la orden lista");
        if let Some(order) = &mut self.order {
            order.state = OrderState::ReadyOrder;
            Self::wait_for_update(ctx, OrderState::ReadyOrder);
        }
    }
}
/// Me informan que la orden fue cancelada, detallando el motivo.
/// Actualiza el estado de la orden a cancelada y voy a esperar por la devolución del pago.
impl Handler<OrderCancelled> for Customer {
    type Result = ();
    fn handle(&mut self, msg: OrderCancelled, _ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Se cancelo la orden porque {:?}. Espero que me hagan el refund",
            msg.reason
        );
        if let Some(order) = &mut self.order {
            order.state = OrderState::Canceled;
        }
    }
}

/// Este mensaje es enviado por el repatidor y me informa que la orden fue retirada.
/// Actualizo el estado de la orden a retirada y me guardo el repartidor asignado.
/// Luego voy a esperar un tiempo, si no se actualizó el estado del pedido, lo voy a cancelar y a esperar una devolución del pago
impl Handler<PickupOrder> for Customer {
    type Result = ();
    fn handle(&mut self, msg: PickupOrder, ctx: &mut Context<Self>) -> Self::Result {
        info!(
            "Me avisa el rider que retiró mi orden del restaurante, a ver si se apura que estoy con hambre"
        );
        if let Some(order) = &mut self.order {
            order.state = OrderState::PickedUpOrder;
            order.assigned_rider = msg.order.assigned_rider;
            Self::wait_for_update(ctx, OrderState::PickedUpOrder);
        }
    }
}

/// Este mensaje es enviado por el nuevo líder y me envía este mensaje.
/// Me guardo su dirección y se reenvían todos los mensajes pendientes que no pudieron enviarse por falta de líder en su momento.
impl Handler<Coordinator> for Customer {
    type Result = ();
    fn handle(&mut self, msg: Coordinator, _ctx: &mut Context<Self>) -> Self::Result {
        info!("{} es el nuevo líder", msg.new_leader);
        self.leader = Some(msg.new_leader);

        for message in self.pending_messages_to_leader.clone() {
            self.send_message(msg.new_leader, message);
        }
        self.pending_messages_to_leader.clear();
    }
}
/// Este mensaje es enviado por el gateway indicando que se realizó la devolución del pago.
/// Recibo la devolucion y me desconecto.
impl Handler<PaymentRefunded> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: PaymentRefunded, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Recibí un refund del gateway, ahora si me voy tranquilo");
        std::process::exit(0);
    }
}

/// Este mensaje es enviado por el repartidor y me informa que la orden fue entregada exitosamente.
/// Recibo el pedido y me desconecto.
impl Handler<OrderDelivered> for Customer {
    type Result = ();
    fn handle(&mut self, _msg: OrderDelivered, _ctx: &mut Context<Self>) -> Self::Result {
        info!("Recibí el pedido, que rico, aguante PedidosRust");
        std::process::exit(0);
    }
}
/// El gateway me informa el resultado de la autorización de pago.
/// Si fue exitosa, envía la orden al restaurante para que se confirme.
/// Si falló, me desconecto con un mensaje de error.
impl Handler<PaymentAuthorizationResponse> for Customer {
    type Result = ();
    fn handle(
        &mut self,
        msg: PaymentAuthorizationResponse,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        if !msg.authorized {
            info!(
                "No me dio la plata para pedir en ese restaurante :(, a fin de mes cobro y vuelvo a pedir"
            );
            std::process::exit(0);
        } else {
            info!(
                "El gateway me dijo que esta bien el pago, ahora si le mando la orden al restaurante"
            );

            let order_clone: Order;

            {
                let order = self
                    .order
                    .as_mut()
                    .expect("Set when sent the authorization");
                order.state = OrderState::PendingOrderConfirmation;
                order_clone = order.clone();
            }

            self.send_message(
                order_clone.restaurant_identifier,
                PedidosRustMessage::Order(order_clone),
            );

            Self::wait_for_update(ctx, OrderState::PendingOrderConfirmation);
        }
    }
}
/// Mensaje enviado por algún TcpSender para avisarnos que nos llego un mensaje o porque sucedio algun otro evento (como conexión o desconexión)
/// Dentro contiene el mensaje
impl Handler<ReceivedMessage> for Customer {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::AvailableRestaurants(available_restaurants) => {
                ctx.address().do_send(available_restaurants)
            }
            PedidosRustMessage::CustomerConnected(customer_connected) => {
                ctx.address().do_send(customer_connected)
            }
            PedidosRustMessage::Disconnection(disconnection) => {
                ctx.address().do_send(disconnection);
            }
            PedidosRustMessage::OrderInPreparation(order_in_prep) => {
                ctx.address().do_send(order_in_prep);
            }
            PedidosRustMessage::OrderReady(order_ready) => {
                ctx.address().do_send(order_ready);
            }
            PedidosRustMessage::PickupOrder(pickup_order) => {
                ctx.address().do_send(pickup_order);
            }
            PedidosRustMessage::OrderCancelled(order_cancelled) => {
                ctx.address().do_send(order_cancelled);
            }
            PedidosRustMessage::OrderDelivered(order_delivered) => {
                ctx.address().do_send(order_delivered);
            }
            PedidosRustMessage::Coordinator(coordinator) => {
                ctx.address().do_send(coordinator);
            }
            PedidosRustMessage::PaymentAuthorizationResponse(authorization_response) => {
                ctx.address().do_send(authorization_response);
            }
            PedidosRustMessage::PaymentRefunded(refunded) => {
                ctx.address().do_send(refunded);
            }

            _ => warn!("Unexpected message: {:?}", msg.message),
        }
    }
}
