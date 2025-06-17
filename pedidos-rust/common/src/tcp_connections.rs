use super::messages::{
    Broadcast, Connection, Disconnection, ReceivedMessage, SendMessageToActor,
    SendMessageToGreaterRestaurants, TcpMessage,
};
use super::tcp_sender::TcpSender;
use crate::actor_identifier::{ActorIdentifier, ActorType};
use crate::config::Config;
use actix::fut::wrap_future;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Recipient, StreamHandler};
use actix_async_handler::async_handler;
use log::{debug, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, split};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::LinesStream;

pub struct TcpConnections {
    /// Identificador del actor principal
    actor_identifier: ActorIdentifier,
    /// Dirección del actor principal
    actor_addr: Option<Recipient<ReceivedMessage>>,
    /// Configuración que contiene las direcciones de los demas actores en la red
    config: Config,
    /// Primer actor y stream con el que se logró establecer conexion (si habia alguno conectado), o None
    first_stream: Option<(ActorIdentifier, TcpStream)>,
    /// Socket listener creado ya bindeado en el addr correspondiente por configuración
    listener: Option<TcpListener>,
    /// Hashmap con los senders para las distintas conexiones activas
    senders: HashMap<ActorIdentifier, Addr<TcpSender>>,
}

impl Actor for TcpConnections {
    type Context = Context<Self>;
    /// Método llamado automáticamente al iniciar el actor TcpConnections.
    /// Si existe una conexión previa almacenada en first_stream, la procesa.
    /// Toma el TcpListener configurado previamente y comienza a aceptar conexiones entrantes de forma asincrónica.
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
        )));
    }
}

/// Acepta conexiones entrantes del TcpListener.
/// Cada vez que una conexión se acepta, lee los primeros dos bytes para obtener el identificador del actor remoto.
/// Si el identificador es válido, envía un mensaje Connection al actor principal TcpConnections.
async fn accept_connection(tcp_connections_addr: Addr<TcpConnections>, listener: TcpListener) {
    while let Ok((mut stream, _addr)) = listener.accept().await {
        let mut buf = [0u8; 2];

        if stream.read_exact(&mut buf).await.is_err() {
            warn!("Error reading identifier of new connection");
            continue;
        }

        let actor_identifier = ActorIdentifier::from_bytes(buf);

        if let Ok(actor_identifier) = actor_identifier {
            tcp_connections_addr.do_send(Connection {
                actor_identifier,
                tcp_stream: stream,
            });
        } else {
            warn!("Bad actor identifier")
        }
    }
}

impl TcpConnections {
    /// Crea una nueva instancia de TcpConnections
    /// Intenta bindear un TcpListener a la direccion obtenida desde config
    /// Si la direccion ta está en uso, devuelve error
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

    /// Intenta conectarse a un restaurante para establecer la conexión inicial
    /// Recorre los restaurantes conocidos por config
    /// Cuando encuentra uno disponible, guarda la conexión en first_stream
    /// Devuelve el identificador del restaurante conectado si tiene exito.
    pub async fn connect_to_restaurant(&mut self) -> Option<ActorIdentifier> {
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

    /// Setea el addr del actor principal (debe hacerse antes de iniciar este actor)
    pub fn set_actor_addr(&mut self, actor_addr: Recipient<ReceivedMessage>) {
        self.actor_addr = Some(actor_addr);
    }

    /// Maneja una nueva conexión dado el actor identifier y el stream correspondiente
    /// Se encarga de crear el actor que la va a manejar y asignandole la responsabilidad de leer del stream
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
                self.actor_addr
                    .clone()
                    .expect("Actor addr has to be set before starting the tcp connections actor"),
                other_identifier,
                Some(write_half),
            )
        });

        self.senders.insert(other_identifier, tcp_sender);
    }

    /// Verifica si ya tiene una conexión con el actor al que se le quiere enviar el mensaje
    /// en cuyo caso le encarga el envío al TcpSender y devuelve true
    /// Si no hay una conexión activa devuelve false.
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

/// Maneja una nueva conexion entrante.
impl Handler<Connection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Connection, ctx: &mut Context<Self>) -> Self::Result {
        self.handle_new_connection(ctx.address().clone(), msg.actor_identifier, msg.tcp_stream);
    }
}
/// Maneja el caso en que algun actor fue desconectado.
impl Handler<Disconnection> for TcpConnections {
    type Result = ();

    fn handle(&mut self, msg: Disconnection, _ctx: &mut Context<Self>) -> Self::Result {
        self.senders.remove(&msg.actor_identifier);
    }
}

/// Trata de conectarse a un actor dado, devolviendo el stream resultante en caso de que sea exitosa la conexión
/// Se encarga tambien de informarle al otro lado del socket que actor es el mismo.
async fn try_connect(
    to_addr: SocketAddr,
    my_identifier: ActorIdentifier,
) -> Result<TcpStream, std::io::Error> {
    let stream = TcpStream::connect(to_addr).await;
    match stream {
        Ok(mut stream) => {
            let buf = my_identifier.to_bytes();
            if let Err(e) = stream.write_all(&buf).await {
                Err(e)
            } else {
                Ok(stream)
            }
        }
        Err(e) => Err(e),
    }
}

/// Mensaje enviado por el actor principal para enviarle un mensaje a otro actor
/// Se verifica si ya hay una conexión existente con ese actor, en cuyo caso se usa para enviarle el mensaje
/// Sino, se trata de establecer una conexión y enviarlo.
#[allow(clippy::unused_unit)]
#[async_handler]
impl Handler<SendMessageToActor> for TcpConnections {
    type Result = ();

    async fn handle(&mut self, msg: SendMessageToActor, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.send_message(&msg) {
            let dest_actor_addr = self
                .config
                .get_addr_for(&msg.actor_identifier)
                .expect("Id given by config is correct");

            let stream_result = try_connect(dest_actor_addr, self.actor_identifier).await;

            if let Ok(stream) = stream_result {
                self.handle_new_connection(_ctx.address().clone(), msg.actor_identifier, stream);
                self.send_message(&msg);
            }
        }
    }
}

/// Envia el mismo mensaje a todos los actores (restaurantes, riders y customers) excepto a si mismo
/// Este mensaje tiene que ser enviado solo por un restaurante
impl Handler<Broadcast> for TcpConnections {
    type Result = ();
    fn handle(&mut self, msg: Broadcast, ctx: &mut Context<Self>) -> Self::Result {
        if self.actor_identifier.actor_type != ActorType::Restaurant {
            debug!("No deberia usar este metodo alguien que no es un restaurante");
            return;
        }

        for id in self.config.get_restaurants_ids() {
            if self.actor_identifier.id == id {
                continue;
            }
            ctx.address().do_send(SendMessageToActor {
                actor_identifier: ActorIdentifier {
                    id,
                    actor_type: ActorType::Restaurant,
                },
                message: msg.message.clone(),
            })
        }

        for id in self.config.get_customers_ids() {
            ctx.address().do_send(SendMessageToActor {
                actor_identifier: ActorIdentifier {
                    id,
                    actor_type: ActorType::Customer,
                },
                message: msg.message.clone(),
            })
        }

        for id in self.config.get_riders_ids() {
            ctx.address().do_send(SendMessageToActor {
                actor_identifier: ActorIdentifier {
                    id,
                    actor_type: ActorType::Rider,
                },
                message: msg.message.clone(),
            })
        }
    }
}

/// Envia un mensaje solo a los restaurantes con id mayor al actual
impl Handler<SendMessageToGreaterRestaurants> for TcpConnections {
    type Result = ();

    fn handle(
        &mut self,
        msg: SendMessageToGreaterRestaurants,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        for id in self.config.get_restaurants_ids() {
            if self.actor_identifier.id < id {
                ctx.address().do_send(SendMessageToActor {
                    actor_identifier: ActorIdentifier {
                        id,
                        actor_type: ActorType::Restaurant,
                    },
                    message: msg.message.clone(),
                })
            }
        }
    }
}
