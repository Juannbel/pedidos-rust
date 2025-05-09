[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/YmMajyCa)

## Idea general
La idea general es tener 4 actores:
- Comensal: el comensal tratará de conectarse con algún restaurante (conoce los puertos en los que deberían estar levantados), y espera a ser contactado por el restaurante líder, que conocerá todos los restaurantes abiertos, y le indicará una lista con los restaurantes que tiene cercanos, junto con sus direcciones. De entre estos, el comensal elige alguno, autoriza el pago del pedido en el gateway, y envía el pedido al restaurante elegido. Después esperará una actualización del restaurante para saber si el pedido fue cancelado por alguna razón o; cuando está siendo preparado y listo para ser retirado. Luego de eso, un repartidor debería conectarse con él para indicarle que está en viaje, y el momento en el que llega.

- Restaurante: manejará los pedidos de los comensales, cuando un comensal le realiza un pedido, le avisa que lo empieza a preparar, lo preparara (modelar algún sleep), y cuando lo termina, le avisa que su pedido está listo, y en ese momento le envía un mensaje al restaurante líder para que le consiga un repartidor. En algún momento, un repartidor se pondrá en contacto con él para avisarle que quiere tomar el reparto, entre los que se contacten le contesta a todos pero solo le confirma el reparto al primero. Espera luego que el repartidor le avise que está retirando el pedido, y luego de eso que lo entregó, en ese momento, pedirá al gateway de pago que sea liberado el pago.
Si un cliente quiere realizar una nueva conexión, el restaurante que reciba la petición le informará al líder para que este le informe de los restaurantes que tenga cerca.
  - Habrá un restaurante líder que será quien consiga un repartidor para los pedidos que haya que entregar, para esto, buscará los n repartidores más cercanos y les enviará una oferta de reparto, con la información del pedido y el restaurante al que hay que contactar para aceptarla. Además, todo restaurante que quiera conectarse, se contacta con este (de forma parecida a lo que hacen los comensales), por lo que sabrá que restaurantes están operando para cuando se conecten los comensales. Cuando le llega la información de un nuevo comensal, se contacta con este enviándole los restaurantes abiertos más cercanos a él. Todo repartidor también empezará por contactarse con este restaurante líder y le enviará actualizaciones de estado periódicas

- Repartidor: el repartidor tratará de conectarse con algún restaurante (lo mismo que el comensal), y espera a ser contactado por el restaurante líder. A partir de este momento, se queda dando vueltas hasta que le llega una oferta de trabajo. Mientras se mueve le envía actualizaciones de su estado al restaurante líder. Una vez que le llegue alguna oferta de trabajo puede aceptarla o no (random o input), si decide aceptarla le envía un mensaje al restaurante, y este debera avisarle si se lo confirma o no. En caso afirmativo, va al restaurante a buscar el pedido, le avisa cuando lo retira (cuando está en la misma ubicación), y se pone en contacto con el comensal para avisarle que está yendo. Después le avisa cuando llega a la ubicación del comensal, tanto al comensal como al restaurante (para que pueda liberar el pago).
 Por las actualizaciones de estado periódicas en este momento el líder se va a dar cuenta de que está libre nuevamente.

- Gateway de pago: será el encargado de aceptar o rechazar los pagos de los comensales. Retendrá el dinero del comensal cuando realice el pedido, si el pago es aceptado le avisará al restaurante para que pueda comenzar a preparar el pedido. Si se completa correctamente el pedido, será contactado por el restaurante y entregará el dinero. En caso de que se cancele el pedido o rechace el pago, devolverá el dinero al comensal.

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
struct Restaurante {
    id : usize,
    ubicacion : Ubicacion,
    restaurantes: Vec<Addr<Restaurante>>,
    restaurante_lider : Option<Addr<Restaure>>,
    pedidos_no_confirmado: HashMap<usize, Pedido>, // Pedidos indexados por su id, pendientes de autorización
    pedidos_en_preparacion: Queue<Pedido>,
    pedidos_a_retirar: HashMap<usize, Pedido>, // pedidos que estan esperando un repartidor
    lider_info : Option<RestauranteLiderInfo>, // si es lider tiene esta informacion
}

// PARA EL LIDER

enum RepartidorState {
    Libre,
    EsperandoConfirmacion(Pedido), // Si estas esperando confirmacion, no aceptas otras ofertas
    YendoARetirarPedido(Pedido),
    LlevandoPedidoAComensal(Pedido)
}

struct RepartidorInfo {
    addr : Addr<Repartidor>,
    ubicacion : Ubicacion,
    estado : RepartidorState,
}

struct RestauranteLiderInfo {
    repartidores_libres : HashMap<usize, RepartidorInfo>,
    repartidores_ocupados : HashMap<usize, RepartidorInfo>,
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
struct GatewayDePago {
    pagos_pendientes : HashMap<usize, Pago>
}
```
---

## Mensajes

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


```rust
// pedido que le envía el comensal al restaurante donde quiere pedir
struct Pedido {
    id_comensal : usize,
    ubicacion_comensal : Ubicacion, 
    comensal :  Addr<Comensal>, // dirección del comensal
    monto : usize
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
    id_pedido : usize,
    restaurante : Addr<Restaurante>, // Restaurante donde se busca el pedido
    ubicacion_restaurante : Ubicacion, 
    ubicacion_comensal : Ubicacion, 
}
```

Cuando el repartidor recibe una oferta de reparto responderá al restaurante (a donde hay que ir a buscar el pedido, no al líder) con un mensaje si desea aceptarla:

```rust
// mensaje que envía el repartidor al restaurante para aceptar el reparto
struct AceptarReparto {
    id_pedido : usize, 
    repartidor : Addr<Repartidor> // repartidor que acepta
}
```

El restaurante confirmará el trabajo al primer repartidor que le envíe el mensaje de AceptarReparto, enviándole el mensaje de ConfirmacionReparto con confirmado en true, a todos los demás AceptarReparto que lleguen después les enviará con false.

```rust
struct ConfirmacionReparto {
    id_pedido : usize, 
    pedido : Pedido,
    confirmado : bool // si fuiste el elegido
}
```

Al recibir una confirmación de reparto, el repartidor pasa a estar ocupado (YendoARetirarPedido), (modelamos el viaje con varios sleep, que van a tener actualizaciones al restaurante líder intermedias) al llegar al restaurante, se comunica con el mismo enviándole un mensaje RetiroPedido, que también envía al comensal para informarle que está yendo a su ubicación.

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

El repartidor informará al restaurante líder su estado en todo momento.

```rust
struct EstadoDeRepartidor {
    id_repartidor : usize, 
    estado : RepartidorState,
    ubicacion : Ubicacion,
}
```

