use std::collections::HashMap;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Recipient, StreamHandler, WrapFuture, ActorFutureExt};
use actix::fut::wrap_future;
use actix_async_handler::async_handler;
use tokio::io::{split, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::LinesStream;
use super::messages::{Connection, Disconnection, ReceivedMessage, SendMessageToActor, TcpMessage};
use super::tcp_sender::TcpSender;
use core::error::Error;
use std::time::Duration;
use crate::pedidos_rust_messages::{NoRestaurantsAvailables, PedidosRustMessage};

pub struct TcpConnections {
    id: usize,
    actor_addr: Recipient<ReceivedMessage>,
    senders: HashMap<usize, Addr<TcpSender>>,
}

impl Actor for TcpConnections {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let addr = format!("localhost:1000{}", self.id);
        let tcp_connections_addr = ctx.address().clone();

        let future = async move {
            let listener        = TcpListener::bind(addr).await.expect("Failed to bind");
            while let Ok((mut stream, addr)) = listener.accept().await {
                println!("New connection from {}", addr);
                let mut buf = [0u8; 1];
                stream.read_exact(&mut buf).await.expect("Failed to read stream");

                tcp_connections_addr.do_send(Connection {
                    id : buf[0] as usize,
                    tcp_stream : stream
                });
            }
        };

        ctx.spawn(wrap_future(future));
    }
}

impl TcpConnections {
    const RESTAURANTS : [usize; 4] = [1, 2, 3, 4];

    pub fn new(id: usize, actor_addr: Recipient<ReceivedMessage>) -> Self {
        TcpConnections {
            id,
            actor_addr,
            senders: HashMap::new(),
        }
    }

    fn handle_new_connection(&mut self, my_addr: Addr<Self>, id: usize, stream: TcpStream) {
        println!("New connection handler opa: {}", id);
        let tcp_sender = TcpSender::create(|ctx| {
            let (read, write_half) = split(stream);
            TcpSender::add_stream(LinesStream::new(BufReader::new(read).lines()), ctx);
            TcpSender::new(my_addr, self.actor_addr.clone(), Some(write_half), id)
        });

        self.senders.insert(id, tcp_sender);

    }
}

impl Handler<Connection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Connection, ctx: &mut Context<Self>) -> Self::Result {
        println!("New connection from id: {}", msg.id);
        self.handle_new_connection(ctx.address().clone(), msg.id, msg.tcp_stream);
    }
}

impl Handler<Disconnection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Disconnection, ctx: &mut Context<Self>) -> Self::Result {
        println!("Disconnecting the tcp sender for actor with id {}", msg.id);
        self.senders.remove(&msg.id);
    }
}


#[async_handler]
impl Handler<SendMessageToActor> for TcpConnections {
    type Result = ();

    async fn handle(&mut self, msg: SendMessageToActor, ctx: &mut Context<Self>) -> Self::Result {
        println!("Connections dic: {:?}", self.senders);
        if self.senders.contains_key(&msg.id) {
            println!("Already connected");
            let sender_addr = self.senders.get(&msg.id).expect("Shouldn`t be in this if branch");
            sender_addr.do_send(TcpMessage {
                message: serde_json::to_string(&msg.message).expect("PedidosRustMessage is serializable")
            });
            // ver si hay que hacer algo con el try next, en principio no

        } else {
            println!("No active connection with id {}, trying to connect", msg.id);
            let msg_dst_id = msg.id.clone();
            let addr = format!("localhost:1000{}", msg_dst_id);

            let my_id_clone = self.id.clone();

            let stream_result = async move {
                let stream = TcpStream::connect(addr).await;
                match stream {
                    Ok(mut stream) => {
                        let buf = [my_id_clone as u8];
                        stream.write_all(&buf).await.expect("Should sent");
                        Ok(stream)
                    },
                    Err(e) => { Err(e) }
                }
            }.await;

            match stream_result {
                Ok(stream) => {
                    self.handle_new_connection(ctx.address().clone(), msg_dst_id, stream);
                    let sender_addr = self.senders.get(&msg.id).expect("Shouldn`t be in this if branch");
                    sender_addr.do_send(TcpMessage {
                        message: serde_json::to_string(&msg.message).expect("PedidosRustMessage is serializable")
                    });
                }
                Err(e) => {
                    println!("Error trying to establish connection with id {}: {}", msg_dst_id, e);
                    if msg.try_next {
                        if msg.id == 4 {
                            // no me quedan mas restaurantes para probar
                            self.actor_addr.do_send(ReceivedMessage {
                                message: PedidosRustMessage::NoRestaurantsAvailables(NoRestaurantsAvailables{}),
                            });
                        } else {
                            ctx.address().do_send(SendMessageToActor{
                                id : msg.id+1,
                                message : msg.message,
                                try_next : true,
                            });
                        }
                    }
                }
            }
        }
    }
}