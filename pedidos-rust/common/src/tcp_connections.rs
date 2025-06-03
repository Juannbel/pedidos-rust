use super::messages::{Connection, Disconnection, ReceivedMessage, SendMessageToActor, TcpMessage};
use super::tcp_sender::TcpSender;
use crate::actor_identifier::{ActorIdentifier, ActorType};
use crate::config::Config;
use actix::fut::wrap_future;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Recipient, StreamHandler};
use actix_async_handler::async_handler;
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, split};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::LinesStream;

pub struct TcpConnections {
    actor_identifier: ActorIdentifier,
    config: Config,
    first_stream: Option<(ActorIdentifier, TcpStream)>,
    listener: Option<TcpListener>,
    actor_addr: Option<Recipient<ReceivedMessage>>,
    senders: HashMap<ActorIdentifier, Addr<TcpSender>>,
}

impl Actor for TcpConnections {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let tcp_connections_addr = ctx.address().clone();

        if let Some(id_and_stream) = self.first_stream.take() {
            self.handle_new_connection(ctx.address().clone(), id_and_stream.0, id_and_stream.1);
        }

        let listener = self
            .listener
            .take()
            .expect("Listener is set before starting the actor");

        ctx.spawn(wrap_future(accept_connection(
            tcp_connections_addr,
            listener,
            self.actor_identifier.actor_type.clone(),
        )));
    }
}

async fn accept_connection(
    tcp_connections_addr: Addr<TcpConnections>,
    listener: TcpListener,
    actor_type: ActorType,
) {
    while let Ok((mut stream, _addr)) = listener.accept().await {
        let mut buf = [0u8; 2];
        stream
            .read_exact(&mut buf)
            .await
            .expect("Failed to read stream");

        let actor_identifier = ActorIdentifier::from_bytes(buf);

        if let Ok(actor_identifier) = actor_identifier {
            tcp_connections_addr.do_send(Connection {
                actor_identifier,
                tcp_stream: stream,
            });
        } else {
            println!("Bad actor identifier")
        }
    }
}

impl TcpConnections {
    pub async fn new(
        actor_identifier: ActorIdentifier,
        config: Config,
    ) -> Result<TcpConnections, String> {
        let addr = config
            .get_addr_for(&actor_identifier)
            .ok_or_else(|| "Bad identifier for actor".to_string())?;
        let listener = TcpListener::bind(&addr)
            .await
            .map_err(|_| "Address already in use".to_string())?;
        Ok(TcpConnections {
            actor_identifier,
            config,
            first_stream: None,
            listener: Some(listener),
            actor_addr: None,
            senders: HashMap::new(),
        })
    }

    pub async fn connect_to_restaurant(&mut self) -> Option<ActorIdentifier> {
        println!("{:?}", self.config.restaurants_info.keys());
        for id in self.config.restaurants_info.keys() {
            if self.actor_identifier.actor_type == ActorType::Restaurant
                && *id == self.actor_identifier.id
            {
                continue;
            }
            let restaurant_identifier = ActorIdentifier::new(*id, ActorType::Restaurant);
            let addr = self
                .config
                .get_addr_for(&restaurant_identifier)
                .expect("Id given by config is correct");

            let stream_result = try_connect(addr, self.actor_identifier).await;

            match stream_result {
                Ok(stream) => {
                    self.first_stream = Some((restaurant_identifier, stream));
                    return Some(restaurant_identifier);
                }
                Err(_) => {
                    continue;
                }
            }
        }

        None
    }

    pub fn set_actor_addr(&mut self, actor_addr: Recipient<ReceivedMessage>) {
        self.actor_addr = Some(actor_addr);
    }

    fn handle_new_connection(
        &mut self,
        tcp_conn_addr: Addr<Self>,
        other_identifier: ActorIdentifier,
        stream: TcpStream,
    ) {
        let tcp_sender = TcpSender::create(|ctx| {
            let (read, write_half) = split(stream);
            TcpSender::add_stream(LinesStream::new(BufReader::new(read).lines()), ctx);
            TcpSender::new(
                tcp_conn_addr,
                self.actor_addr.clone().unwrap(),
                other_identifier,
                Some(write_half),
            )
        });

        self.senders.insert(other_identifier, tcp_sender);
    }

    fn send_message(&mut self, msg: &SendMessageToActor) -> bool {
        if let Some(sender_addr) = self.senders.get(&msg.actor_identifier) {
            sender_addr.do_send(TcpMessage {
                message: serde_json::to_string(&msg.message)
                    .expect("PedidosRustMessage is serializable"),
            });
            true
        } else {
            false
        }
    }
}

impl Handler<Connection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Connection, ctx: &mut Context<Self>) -> Self::Result {
        self.handle_new_connection(ctx.address().clone(), msg.actor_identifier, msg.tcp_stream);
    }
}

impl Handler<Disconnection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        self.senders.remove(&msg.actor_identifier);
    }
}

async fn try_connect(
    addr: SocketAddr,
    my_identifier: ActorIdentifier,
) -> Result<TcpStream, std::io::Error> {
    let stream = TcpStream::connect(addr).await;
    match stream {
        Ok(mut stream) => {
            let buf = my_identifier.to_bytes();
            stream.write_all(&buf).await.expect("Should sent");
            Ok(stream)
        }
        Err(e) => Err(e),
    }
}

#[async_handler]
impl Handler<SendMessageToActor> for TcpConnections {
    type Result = ();

    async fn handle(&mut self, msg: SendMessageToActor, ctx: &mut Context<Self>) -> Self::Result {
        if !self.send_message(&msg) {
            let addr = self
                .config
                .get_addr_for(&self.actor_identifier)
                .expect("Id given by config is correct");

            let stream_result = try_connect(addr, self.actor_identifier).await;

            if let Ok(stream) = stream_result {
                self.handle_new_connection(ctx.address().clone(), msg.actor_identifier, stream);
                self.send_message(&msg);
            } else {
                println!(
                    "Error trying to establish connection with identifier {:?}",
                    msg.actor_identifier
                );
            }
        }
    }
}
