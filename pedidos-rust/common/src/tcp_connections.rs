use std::collections::HashMap;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Recipient, StreamHandler};
use actix::fut::wrap_future;
use actix_async_handler::async_handler;
use tokio::io::{split, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::LinesStream;
use super::messages::{Connection, ReceivedMessage, SendMessageToActor, TcpMessage};
use super::tcp_sender::TcpSender;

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
    pub fn new(id: usize, actor_addr: Recipient<ReceivedMessage>) -> Self {
        TcpConnections {
            id,
            actor_addr,
            senders: HashMap::new(),
        }
    }

    fn handle_new_connection(&mut self, id: usize, stream: TcpStream) {
        println!("New connection handler opa: {}", id);
        let tcp_sender = TcpSender::create(|ctx| {
            let (read, write_half) = split(stream);
            TcpSender::add_stream(LinesStream::new(BufReader::new(read).lines()), ctx);
            TcpSender::new(self.actor_addr.clone(), Some(write_half), id)
        });

        self.senders.insert(id, tcp_sender);

    }
}

impl Handler<Connection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Connection, _ctx: &mut Context<Self>) -> Self::Result {
        println!("NUEVA CONEXION DESDE EL ID {}", msg.id);
        self.handle_new_connection(msg.id, msg.tcp_stream);
    }
}


#[async_handler]
impl Handler<SendMessageToActor> for TcpConnections {
    type Result = ();

    async fn handle(&mut self, msg: SendMessageToActor, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Ahora el dict es: {:?}", self.senders);
        if self.senders.contains_key(&msg.id) {
            println!("YA LA TENIA PA");
            let sender_addr = self.senders.get(&msg.id).expect("Shouldn`t be in this if branch");
            sender_addr.do_send(TcpMessage {
                message: serde_json::to_string(&msg.message).expect("PedidosRustMessage is serializable")
            })

        } else {
            println!("NO LA TENIA PA");
            let msg_id = msg.id.clone();
            let addr = format!("localhost:1000{}", msg_id);

            let id_clone = self.id.clone();

            let stream_result = async move {
                let stream = TcpStream::connect(addr).await;
                match stream {
                    Ok(mut stream) => {
                        let buf = [id_clone as u8];
                        stream.write_all(&buf).await.expect("Should sent");
                        Ok(stream)
                    },
                    Err(e) => { Err(e) }
                }
            }.await;

            match stream_result {
                Ok(stream) => {
                    self.handle_new_connection(msg_id, stream);
                    let sender_addr = self.senders.get(&msg.id).expect("Shouldn`t be in this if branch");
                    sender_addr.do_send(TcpMessage {
                        message: serde_json::to_string(&msg.message).expect("PedidosRustMessage is serializable")
                    })
                }
                Err(e) => {
                    println!("ERROR conectando {}", e);
                }
            }
        }
    }
}

