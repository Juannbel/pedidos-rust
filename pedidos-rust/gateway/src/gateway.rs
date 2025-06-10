use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::actor_identifier::{ActorIdentifier, ActorType};
use common::config::Config;
use common::messages::{ReceivedMessage, SendMessageToActor};
use common::pedidos_rust_messages::{
    NewRestaurant, PaymentAuthorization, PaymentAuthorizationResponse, PaymentRefunded,
    PaymentReleased, PedidosRustMessage, RefundPayment, ReleasePayment,
};
use common::tcp_connections::TcpConnections;
use rand::{Rng, rng};
use std::collections::HashMap;

struct Payment {
    amount: usize,
    customer: ActorIdentifier,
    restaurant: ActorIdentifier,
}

pub(crate) struct Gateway {
    identifier: ActorIdentifier,
    connections: Addr<TcpConnections>,
    // La clave es el customer
    pending_payments: HashMap<ActorIdentifier, Payment>,
}

impl Gateway {
    const AUTHORIZATION_RATE : f64 = 0.8;
    pub async fn new(id: usize, config: Config) -> Result<Addr<Gateway>, String> {
        let identifier = ActorIdentifier::new(id, ActorType::Gateway);

        let mut connections = TcpConnections::new(identifier, config)
            .await
            .map_err(|_| "Id already in use".to_string())?;

        let my_addr = Gateway::create(move |ctx| {
            connections.set_actor_addr(ctx.address().recipient());
            Self {
                identifier,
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
}

impl Actor for Gateway {
    type Context = Context<Self>;
}

impl Handler<PaymentAuthorization> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: PaymentAuthorization, ctx: &mut Self::Context) -> Self::Result {
        println!(
            "Quieren que autorize el pago de {} pesos desde {} a {}",
            msg.monto, msg.customer, msg.restaurant
        );
        let mut rng = rng();
        let authorized = rng.random_bool(Self::AUTHORIZATION_RATE);
        if authorized {
            let payment = Payment {
                customer: msg.customer,
                restaurant: msg.restaurant,
                amount: msg.monto,
            };

            self.pending_payments.insert(msg.customer, payment);
            println!("Autorizado")
        } else {
            println!("No le alcanzo la plata")
        }

        self.send_message(
            msg.customer,
            PedidosRustMessage::PaymentAuthorizationResponse(PaymentAuthorizationResponse {
                customer: msg.customer,
                authorized,
            }),
        )
    }
}

impl Handler<RefundPayment> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: RefundPayment, ctx: &mut Self::Context) -> Self::Result {
        let customer_payment = self.pending_payments.remove(&msg.customer);
        if let Some(payment) = customer_payment {
            println!("Devolucion de {} pesos a {}", payment.amount, msg.customer);
        }

        self.send_message(
            msg.customer,
            PedidosRustMessage::PaymentRefunded(PaymentRefunded {}),
        )
    }
}

impl Handler<ReleasePayment> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: ReleasePayment, _ctx: &mut Self::Context) -> Self::Result {
        let customer_payment = self.pending_payments.remove(&msg.customer);
        if let Some(payment) = customer_payment {
            println!(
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
            _ => println!("Unexpected message: {:?}", msg.message),
        }
    }
}
