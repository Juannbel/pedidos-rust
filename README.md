[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/YmMajyCa)

## Idea general
La idea general es tener 4 actores:
- **Comensal**: el comensal tratará de conectarse con algún restaurante, y espera a ser contactado por el restaurante líder, que conocerá todos los restaurantes abiertos, y le indicará una lista con los restaurantes que tiene cercanos, junto con sus direcciones. De entre estos, el comensal elige alguno, autoriza el pago del pedido en el gateway, y envía el pedido al restaurante elegido. Después esperará una actualización del restaurante para saber si el pedido fue cancelado por alguna razón o; cuando está siendo preparado y listo para ser retirado. Luego de eso, un repartidor debería conectarse con él para indicarle que está en viaje, y el momento en el que llega.

- **Restaurante**: manejará los pedidos de los comensales, cuando un comensal le realiza un pedido, le avisa que lo empieza a preparar, lo preparara (modelar algún sleep), y cuando lo termina, le avisa que su pedido está listo, y en ese momento le envía un mensaje al restaurante líder para que le consiga un repartidor. En algún momento, un repartidor se pondrá en contacto con él para avisarle que quiere tomar el reparto, entre los que se contacten le contesta a todos pero solo le confirma el reparto al primero. Espera luego que el repartidor le avise que está retirando el pedido, y luego de eso que lo entregó, en ese momento, pedirá al gateway de pago que sea liberado el pago.
Si un cliente quiere realizar una nueva conexión, el restaurante que reciba la petición le informará al líder para que este le informe de los restaurantes que tenga cerca.
  - Habrá un restaurante líder que será quien consiga un repartidor para los pedidos que haya que entregar, para esto, buscará los n repartidores más cercanos y les enviará una oferta de reparto, con la información del pedido y el restaurante al que hay que contactar para aceptarla. Además, todo restaurante que quiera conectarse, se contacta con este (de forma parecida a lo que hacen los comensales), por lo que sabrá que restaurantes están operando para cuando se conecten los comensales. Cuando le llega la información de un nuevo comensal, se contacta con este enviándole los restaurantes abiertos más cercanos a él. Todo repartidor también empezará por contactarse con este restaurante líder y le enviará actualizaciones de estado periódicas. También funciona como backup para los demas restaurantes, guardando la información de sus pedidos por si se caen.

- **Repartidor**: el repartidor tratará de conectarse con algún restaurante (lo mismo que el comensal), y espera a ser contactado por el restaurante líder. A partir de este momento, se queda dando vueltas hasta que le llega una oferta de trabajo. Mientras se mueve le envía actualizaciones de su estado al restaurante líder. Una vez que le llegue alguna oferta de trabajo puede aceptarla o no (random o input), si decide aceptarla le envía un mensaje al restaurante, y este debera avisarle si se lo confirma o no. En caso afirmativo, va al restaurante a buscar el pedido, le avisa cuando lo retira (cuando está en la misma ubicación), y se pone en contacto con el comensal para avisarle que está yendo. Después le avisa cuando llega a la ubicación del comensal, tanto al comensal como al restaurante (para que pueda liberar el pago).
 Por las actualizaciones de estado periódicas en este momento el líder se va a dar cuenta de que está libre nuevamente.

- **Gateway de pago**: será el encargado de aceptar o rechazar los pagos de los comensales. Retendrá el dinero del comensal cuando realice el pedido, si el pago es aceptado le avisará al restaurante para que pueda comenzar a preparar el pedido. Si se completa correctamente el pedido, será contactado por el restaurante y entregará el dinero. En caso de que se cancele el pedido o rechace el pago, devolverá el dinero al comensal.

---

## Estados internos
### Ubicación
```rust 
struct Ubicacion {
    x: usize,
    y: usize,
}
```

### Comensal
```rust
struct Comensal {
    // podría ser el puerto al que está conectado
    id : usize,
    ubicacion : Ubicacion,
    // restaurantes semilla para iniciar su conexión
    restaurantes : Vec<Addr<Restaurante>>,
    restaurante_lider : Option<Addr<Restaurante>>,
    gateway_pago : Addr<GatewayDePago>,
}
``` 

### Restaurante

```rust

struct InfoPedidosRestaurante {
    pedidos_no_confirmado: HashMap<usize, Pedido>, // Pedidos indexados por su id, pendientes de autorización
    pedidos_en_preparacion: Queue<Pedido>,
    // pedidos que están esperando un repartidor (están listos en el restaurante)
    pedidos_a_retirar: HashMap<usize, Pedido>,
    // ya los tiene el repartidor que esta dentro de la info del pedido
    pedidos_retirados: HashMap<usize, Pedido>,
}

struct Restaurante {
    id : usize,
    ubicacion : Ubicacion,
    restaurante_lider : Option<Addr<Restaurante>>,
    info_pedidos_restaurante: InfoPedidosRestaurante,
    lider_info : Option<RestauranteLiderInfo>, // si es lider tiene esta información
    backup_info : Option<InfoPedidosRestaurante>, // si es el backup tiene esta información del lider
}

// PARA EL LIDER

enum RepartidorState {
    Libre,
    EsperandoConfirmacion(Pedido), // Si estás esperando confirmación, no aceptas otras ofertas
    YendoARetirarPedido(Pedido),
    LlevandoPedidoAComensal(Pedido)
}

struct RepartidorInfo {
    addr : Addr<Repartidor>,
    ubicacion : Ubicacion,
    estado : RepartidorState,
}

struct RestauranteLiderInfo {
    // restaurantes que están conectados
    restaurantes: Vec<Addr<Restaurante>>,
    repartidores_libres : HashMap<usize, RepartidorInfo>,
    repartidores_ocupados : HashMap<usize, RepartidorInfo>,
    restaurante_backup_id : usize, // Quien tiene mi inforación de los pedidos
    // backup de los estados de los restaurantes por si alguno se cae
    backup : HashMap<usize, InfoPedidosRestaurante>
}
```

### Repartidor
```rust

struct Repartidor {
    id : usize,
    ubicacion : Ubicacion,
    restaurantes : Vec<Addr<Restaurante>>,
    restaurante_lider : Option<Addr<Restaure>>,
    estado_actual : RepartidorState,
}
```

### Gateway de pago
```rust
struct Pago {
    monto : usize,
    id_comenzal : usize,
    comenzal : Addr<Comenzal>,
    restaurante : Addr<Restaurante>,
}

struct GatewayDePago {
    pagos_pendientes : HashMap<usize, Pago>
}
```
---

## Mensajes

### Flujo de un pedido

```rust
// lo envía el comensal al primer restaurante que logra contactar
// y es reenviado por el restaurante que lo recibe al restaurante líder
struct NuevoComensal {
    id_comensal : usize,
    ubicacion : Ubicacion,
    comensal : Addr<Comensal>
}
```

```rust
// lo envía el restaurante líder al nuevo comensal, únicamente con los restaurantes que son cercanos a su ubicación
struct RestaurantesDisponibles {
    restaurantes : Vec<Addr<Restaurante>>
    
}
```

![Conexion de un comensal](./img/Mensajes-conexión-comensal-pedido.svg)

```rust
// pedido que le envía el comensal al restaurante donde quiere pedir
struct Pedido {
    id_comensal : usize,
    ubicacion_comensal : Ubicacion, 
    comensal :  Addr<Comensal>, // dirección del comensal
    monto : usize,
    // esto va en None pero se usa después como parte de estado interno de restaurante
    repartidor_asignado : Option<Addr<Repartidor>>,
}
```


```rust
// mensaje que envía el comensal al gateway de pagos
struct PedidoAutorizacionPago {
    id_comensal : usize, 
    restaurante :  Addr<Restaurante>, // dirección del restaurante donde se hizo el pedido
    monto : usize,
    datos_tarjeta : usize,
}
```

```rust
// mensaje que envía el gateway de pagos al restaurante
struct RespuestaAutorizacionPago {
    id_comensal : usize, 
    monto : usize,
    autorizado : bool,
}
```

A partir de esto, el restaurante puede avisarle al comensal que su pedido está siendo preparado, o que su pago fue rechazado.

```rust
enum MotivoCancelacion {
    PagoRechazado,
    NoHayRepartidor,
    FaltaDeStock,
    Err(Err) // Error inesperado de otro tipo
}

// mensaje que envía el restaurante al comensal si su pago fue rechazado
// Si el motivo no es pago rechazado, se lo envía al gateway de pago también para que le devuelva la plata al comensal
struct PedidoCancelado {
    id_pedido : usize,
    motivo : MotivoCancelacion 
}

// Si el pago fue correcto y el pedido aceptado
struct PedidoEnPreparacion {}
```

Una vez que el restaurante termina de preparar el pedido le envía la actualización al comensal

```rust
// mensaje que envía el restaurante al comensal cuando su pedido esta listo
struct PedidoPreparado {}
```

En el mismo momento, el restaurante se pondrá en contacto con el líder para que un repartidor se encargue de la entrega

```rust
// mensaje que envía el restaurante al restaurante líder cuando su pedido está listo
struct BuscarRepartidor {
    id_pedido : usize,
    restaurante : Addr <Restaurante>, // restaurante que necesita un repartidor
    ubicacion_restaurante : Ubicacion 
}
```

El restaurante líder al recibir el mensaje de buscar repartidor, calcula cuáles son los repartidores libres cercanos a ese restaurante y les envía un mensaje de oferta

```rust
// mensaje que envía el restaurante líder a los repartidores cercanos
struct OfertaDeReparto {
    // contiene ya la info del pedido
    pedido: Pedido
}
```

![Preparacion de pedido](./img/preparación-de-pedido-y-busqueda-repartidor.svg)

Cuando el repartidor recibe una oferta de reparto responderá al restaurante (a donde hay que ir a buscar el pedido, no al líder) con un mensaje si desea aceptarla:

```rust
// mensaje que envía el repartidor al restaurante para aceptar el reparto
struct AceptarReparto {
    repartidor : Addr<Repartidor> // repartidor que acepta
}
```

A cada repartidor que le envíe el aceptar reparto le enviará un ConfirmacionReparto con el id del repartidor elegido (el primer AceptarReparto que haya llegado)
```rust
struct ConfirmacionReparto {
    id_pedido : usize,
    id_repartidor_elegido : usize,
}
```

![Aceptar repartidor](./img/aceptar-repartidor.svg)


Al recibir una confirmación de reparto, el repartidor pasa a estar ocupado (YendoARetirarPedido), (modelamos el viaje con varios sleep, que van a tener actualizaciones al restaurante líder intermedias) al llegar al restaurante, se comunica con el mismo enviándole un mensaje RetiroPedido, que también envía al comensal para informarle que está yendo a su ubicación.
La idea de enviar la oferta, esperar a ver quien acepta, y realizar una confirmación la basamos en una especia de commit de 2 fases/eleccion de lider (ya que se está eligiendo al repartidor que antes contesta). Lo incluimos como uno de los dos algoritmos vistos en clase que tienen que estar en el trabajo.

```rust
struct RetiroPedido {
    id_pedido : usize
}
```

Ahora el repartidor pasa a estar LlevandoPedidoAComensal, (modelamos el viaje con varios sleep donde también se irá informando el estado al líder), al llegar a la ubicación del comensal, le envía un mensaje tanto al comensal, como al restaurante:

```rust
struct PedidoEntregado {
    id_pedido : usize
}
```

Aquí el repartidor pasará nuevamente a estar libre, el restaurante líder se entera de esto por las actualizaciones periódicas de estado.
En este momento, el restaurante podrá solicitar al gateway de pago que libere el pago anteriormente autorizado para este pedido con el mensaje.

```rust
struct LiberarPago {
    id_pedido : usize
}
```

![Entrega](./img/mensajes-retiro-entrega-de-pedido.svg)

El repartidor informará al restaurante líder su estado en todo momento.

```rust
struct EstadoDeRepartidor {
    id_repartidor : usize, 
    estado : RepartidorState,
    ubicacion : Ubicacion,
}
```

### Backup

Para poder recuperar estados de los restaurantes que puedan caerse, el lider mantendrá la información de los pedidos de todos estos.
Dentro de su struct RestauranteLiderInfo tiene un hashmap backup que para cada id de restaurante tiene su información de pedidos.
Ante una caida de un restaurante que posteriormente se reconecta, el lider le facilita esta información para que pueda seguir operando.
Por cada cambio de estado de un pedido, ya sea porque se terminó de preparar, es un pedido nuevo, etc, los restaurantes deberán entonces comunicar este cambio de estado para que actualice su backup

El punto de falla es entonces que se caiga el restaurante lider, perdiendo su información de pedidos y de los repartidores, para evitar esto el lider elegirá tener un restaurante de réplica,
para elegirlo, toma el restaurante conectado de mayor ID (si el se cae, es el que al momento tiene más chances de ser el lider).

Al elegir la replica, el lider le enviará su información de pedidos. Y luego por cada cambio de estado de su información de pedidos, le enviará una actualización.

```rust
struct BackupInicial {
    restaurante_info : InfoPedidosRestaurante,
}
```



```rust
enum EstadoPedido {
    PedidoPendiente,
    PedidoEnPreparacion,
    PedidoListo,
    PedidoRetirado,
    Eliminado,
}

struct ActualizacionBackup {
    pedido_info : Pedido,
    nuevo_estado : EstadoPedido
}
```

### Elección de lider
Para la elección del lider decidimos utilizar el algoritmo de bully, siendo entonces la segunda herramienta de concurrencia distribuida utilizada.

Al detectar que el restaurante lider se cayó (dejo de contestar), se envía un mensaje election con el id propio a todos los que tengan ID mayor.

```rust
struct Election {
    id_restaurante: usize,
}
```

Si el mensaje es recibido por algun restaurante de ID mayor, este contestará un OK, indicando que el es quien continúa el proceso de elección.
En este punto, quien contestó el OK enviará election a todos los que tengan ID mayor, y asi sucesivamente

```rust
struct OK {}
```

Una vez que el restaurante que está llevando a cabo el proceso de elección no reciba ningun OK luego de cierto timeout, se proclamará como líder, enviando a todos los restaurantes y repartidores el mensaje COORDINATOR
```rust
struct Coordinator {
    id_restaurante_lider : usize,
}
```

Al recibir este mensaje, los repartidores cambiarán el restaurante lider por lo que le empezarán a enviar a él sus actualizaciones de posición y estado.
De esta forma, el nuevo lider obtendrá información del estado de todos los repartidores.

Uno de los restaurantes que recibe el mensaje coordinator, tendrá algún backup de la información de pedidos del lider anterior, en este punto, se la enviará al nuevo lider.
Además, todos los restaurantes enviarán su estado de pedidos actual (InfoPedidosRestaurantes), para luego ir solo avisando de actualizaciones.
Gracias a que todos tienen que enviar su información de pedidos, aquí es cuando el lider sabra que restaurantes están conectados

Luego de estos dos pasos, el lider ya tiene toda la información que necesita, y solo necesita elegir su réplica, a la que le enviará su información de pedidos como se explicó en la sección de Backup


### Caida de un repartidor

Al caerse un repartidor, el restaurante lider aún tendrá su última información por las actualizaciones que le fue enviando.

En caso de que este repartidor se reconecte (va a contactar al lider en algún momento), este le envía su último estado para que pueda retomarlo

Si no tenía ningun pedido asignado, no hay problema.
Si tenía un pedido asignado pero aún no lo había buscado en el restaurante se esperará un tiempo a que se reconecte, y en caso de no reconectarse se buscará un nuevo repartidor (y se le des-asignará el pedido en el estado que mantiene el lider por si luego se reconecta).

Si ya había buscado el pedido, se esperará un tiempo a su reconexión, en caso de no reconectarse, el comensal solicitará la devolución del pago al gateway de pago

Si se cae un repartidor y antes de que se reconecte se cae el lider ese estado se pierde (En principio no pensamos recuperar este caso)

### Caida de un comensal

Si el comensal no había hecho ningun pedido aún, nadie se entera y no hay problema (tampoco hizo ningun pago), no hay estado a recuperar

Si había hecho un pedido que aún no se había terminado de preparar, el restaurante es quien se dará cuenta de esto (al querer enviarle un PedidoPreparado), esperará un tiempo antes de descartar el pedido (en ese caso se le avisaría al lider también que se eliminó el pedido, y se procede a liberar el pago del gateway por ser culpa del comensal).

En caso de que se reconecte el comensal antes de dar por eliminado el pedido, el restaurante lider, mirando por los pedidos de backup que tiene de todos los restaurantes se dará cuenta por lo que le avisa al restaurante asignado para que ahora si le envíe el mensaje de que tiene un pedido listo (junto con la información de ese pedido), y se procederá entonces a buscar un repartidor.

Si su pedido ya había sido asignado a un repartidor, entonces quien se dará cuenta será ese repartidor al querer informarle que está retirando su pedido, aquí espera durante un tiempo:
- Si después de ese tiempo el restaurante lider no se comunicó avisándole que el cliente se reconectó, le avisa al restaurante de donde retiró el pedido que lo elimine y pasa a estar libre (se confirma el pago por ser culpa del cliente)
- Si el comensal se reconecta, este se comunicará con el restaurante lider, el cual verá dentro de los backups que ya tiene un pedido en estado retirado, por lo que el lider va a contactar al repartidor avisandole, para que ahora si pueda informarle que retiro su pedido y se lo entregue. 

Si un repartidor ya se lo estaba llevando (ya estaba avisado que su pedido fue retirado) pasa algo similar al caso anterior, el reparatidor se va a dar cuenta cuando le quiera decir que el pedido fue entregado.
Se maneja de forma similar al caso anterior, espera cierto tiempo antes de informar que simplemente debe eliminarse el pedido (se confirma el pago al restaurante por ser culpa del cliente). Si en este tiempo el cliente se reconecta, el restaurante lider, al igual que en el otro caso, lo contactará avisándole que se reconectó y puede completar la entrega.

### Caida de un restaurante

Al igual que con los comensales, si no tenía pedidos no hay información a recuperar.

Si el que se da cuenta es un comensal por querer pedir allí (el lider le había dicho que estaba abierto pero ahora cerro), puede probar con otro (antes tiene que pedir que le devuelvan el pago, el gateway ya también se va a dar cuenta que el restaurante no está conectado).

Si el pedido estaba en preparación, se dará cuenta el cliente de la caida (luego de un tiempo esperando que le avisen que su pedido fue preparado), en este caso, pide la devolución del pago al gateway y avisa al restaurante lider que lo cancele (tambien tratará de avisar al restaurante donde había hecho el pedido).

Si el que se da cuenta es un repartidor cuando va a retirar un pedido, espera un cierto tiempo, en el cual en caso de una reconexión debería ser contactado por ese restaurante.
Sino, pasa a estar libre y le avisa al comensal que su pedido fue cancelado, y el comensal hace lo mismo que en el caso anterior, le avisa al lider y pide devolución al gateway.

Si el que se da cuenta es un repartidor cuando entrega el pedido (porque le avisa al restaurante que puede pedir el pago), lo que hace es avisarle directamente al lider que ese pedido fue completado, y es este quien realiza la liberación del pago.

Si el restaurante se reconecta, le pedirá al restaurante lider la información de sus pedidos. Luego, deberá informar a los repartidores que tenia asignados y aun no se desconectaron (si ya dieron por cancelado ni siquiera los va a tener en su información, el lider los habrá quitado) que volvió para que continuen su tarea. Si hay pedidos listos sin repartidor, hace como cuando recien los termina de preparar, pidiendo al lider que busque un repartidor. Y continuará con los pedidos que están en preparación.

## Comunicación

Para todas las comunicaciones vamos a usar TCP para no tener que complicarnos con la recepción o no de mensajes.
Habrá un archivo de configuración que tendrá los ids de los distintos restaurantes, repartidores y comensales, junto con sus direcciones.
De esta forma, cualquiera puede querer enviarle un mensaje a cualquier otro actor usando el id único del mismo.

Cada actor tendrá un actor por debajo encargado de sus comunicaciones, abstrayendo esta complejidad del actor principal.
Al querer el actor principal enviar un mensaje al actor x, si no se tiene una comunicación con este, se realiza una conexión usando los datos de configuración.
Un actor tambien deberá encargarse de recibir las conexiones entrantes.

Por cada conexión habrá un actor receiver encargado de recibir los mensajes, decodearlos, y ponerlos en el buzón del actor principal.

La forma de darse cuenta de una desconexión es al momento de querer hacer el read o el write en el stream, en este caso se enviará al buzón del actor principal un mensaje informando la desconexión de ese actor, para que la maneje como sea necesario.
