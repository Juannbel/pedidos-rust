use std::option::Option;
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::Config;
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    PaymentAuthorization, PaymentAuthorizationResponse, PaymentRefunded, PaymentReleased,
    PedidosRustMessage, RefundPayment, ReleasePayment,
};
use common::tcp_connections::TcpConnections;
use log::{debug, info, warn};
use rand::{Rng, rng};
use std::collections::HashMap;
use std::{env, io};

struct Payment {
    /// Monto del pedido a realizar
    amount: usize,
    /// Identificador del customer a realizar el pedido
    customer: ActorIdentifier,
    /// Identificador del restaurant
    restaurant: ActorIdentifier,
}

pub(crate) struct Gateway {
    connections: Addr<TcpConnections>,
    // La clave es el customer
    pending_payments: HashMap<ActorIdentifier, Payment>,
}

impl Gateway {
    const AUTHORIZATION_RATE: f64 = 0.8;
    pub async fn new(id: usize, config: Config) -> Result<Addr<Gateway>, String> {
        let identifier = ActorIdentifier::new(id, ActorType::Gateway);

        let mut connections = TcpConnections::new(identifier, config)
            .await
            .map_err(|_| "Id already in use".to_string())?;

        let my_addr = Gateway::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                connections: connections.start(),
                pending_payments: HashMap::new(),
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

    fn get_authorized_from_stdin() -> Option<bool> {
        let mut input_string = String::new();
        info!("Desea autorizar este pago? y/n");
        if io::stdin()
            .read_line(&mut input_string)
            .is_err() {
            warn!("Error leyendo stdin, eligiendo aleatoriamente");
            return None;
        }

        let authorize_input = input_string.trim();

        if authorize_input == "y" {
            Some(true)
        } else if authorize_input == "n" {
            Some(false)
        } else {
            warn!("Entrada invalida, eligiendo aleatoriamente");
            None
        }
    }
}

impl Actor for Gateway {
    type Context = Context<Self>;
}

/// Este mensaje es enviado por un cliente y Maneja una solicitud de autorización de pago.
/// El pago puede ser autorizado o rechazado.
/// En ambos casos, se notifica al cliente con la respuesta correspondiente.
impl Handler<PaymentAuthorization> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: PaymentAuthorization, _ctx: &mut Self::Context) -> Self::Result {
        info!(
            "Quieren que autorize el pago de {} pesos desde {} a {}",
            msg.monto, msg.customer, msg.restaurant
        );
        let mut rng = rng();

        let ask_for_input = env::var("INPUT").is_ok();
        let mut authorized: Option<bool> = None;
        if ask_for_input {
            authorized = Self::get_authorized_from_stdin();
        }


        if authorized.is_none() {
            authorized = Some(rng.random_bool(Self::AUTHORIZATION_RATE))
        }

        if authorized.expect("Setted randomly if none") {
            let payment = Payment {
                customer: msg.customer,
                restaurant: msg.restaurant,
                amount: msg.monto,
            };

            self.pending_payments.insert(msg.customer, payment);
            info!("Autorizado")
        } else {
            info!("No le alcanzo la plata")
        }

        self.send_message(
            msg.customer,
            PedidosRustMessage::PaymentAuthorizationResponse(PaymentAuthorizationResponse {
                customer: msg.customer,
                authorized: authorized.expect("setted if none"),
            }),
        )
    }
}

/// Este mensaje es enviado por un restaurante y maneja una solicitud de devolución.
/// Si existe un pago pendiente al cliente, se elimina y se notifica al cliente que la devolución fue realizado.
impl Handler<RefundPayment> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: RefundPayment, _ctx: &mut Self::Context) -> Self::Result {
        let customer_payment = self.pending_payments.remove(&msg.customer);
        if let Some(payment) = customer_payment {
            info!("Devolucion de {} pesos a {}", payment.amount, msg.customer);
        }

        self.send_message(
            msg.customer,
            PedidosRustMessage::PaymentRefunded(PaymentRefunded {}),
        )
    }
}

/// Este mensaje es enviado por un restaurante y maneja una solicitud de liberación de pago.
/// Si existe un pago pendiente asociado al customer, se elimina y se notifica al restaurante con el monto liberado y el customer.
impl Handler<ReleasePayment> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: ReleasePayment, _ctx: &mut Self::Context) -> Self::Result {
        let customer_payment = self.pending_payments.remove(&msg.customer);
        if let Some(payment) = customer_payment {
            info!(
                "Libero {} pesos al {} por la orden de {}",
                payment.amount, payment.restaurant, payment.customer
            );
            self.send_message(
                payment.restaurant,
                PedidosRustMessage::PaymentReleased(PaymentReleased {
                    amount: payment.amount,
                    customer: payment.customer,
                }),
            );
        }
    }
}

impl Handler<ReceivedMessage> for Gateway {
    type Result = ();
    fn handle(&mut self, msg: ReceivedMessage, ctx: &mut Context<Self>) -> Self::Result {
        match msg.message {
            PedidosRustMessage::PaymentAuthorization(payment_authorization) => {
                ctx.address().do_send(payment_authorization)
            }
            PedidosRustMessage::RefundPayment(refund_payment) => {
                ctx.address().do_send(refund_payment)
            }
            PedidosRustMessage::ReleasePayment(release_payment) => {
                ctx.address().do_send(release_payment)
            }
            PedidosRustMessage::Disconnection(_disconnection) => {}
            _ => debug!("Unexpected message: {:?}", msg.message),
        }
    }
}
