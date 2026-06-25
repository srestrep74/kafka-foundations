# Lección 1: Event Streaming - El paradigma que cambió los datos

---

## Tema
### Event Streaming y la necesidad de una plataforma de datos en tiempo real.

---

# Objetivo de la lección 1

Antes de hablar de Kafka debemos de responder una pregunta mucho más fundamental: **¿Por qué alguien inventó Kafka?**

- No fue para hacer enviar mensajes.
- No fue para hacer microservicios.
- No fue para reemplazar bases de datos.

Kafka nació porque las arquitecturas tradicionales no podían manejar correctamente el flujo de información en empresas modernas.

---

## El problema fundamental

Imagina una empresa como:
- Amazon
- Netflix
- Uber
- Mercado Libre

Cada segundo ocurren miles o millones de cosas:
- Un usuario inicia sesión.
- Un producto es comprado.
- Un pago es aprobado.
- Un conductor acepta un viaje.
- Un pedido es despachado.
- Un correo es enviado.

Cada una de esas cosas es un hecho del negocio.

---

## ¿Qué es un hecho del negocio?

Un hecho es algo que ya ocurrió.

Ejemplos : 
- OrderCreated
- PaymentApproved
- UserRegistered
- ProductAddedToCart
- ShipmentDelivered

Aquí hay que observar algo importante: **todos están en pasado porque representan algo que YA ocurrió**.

---

## Primera idea fundamental

> **Los negocios son flujos continuos de eventos**

No son tablas, no son APIs, no son pantallas. Son eventos ocurriendo constantemente.

````mermaid
flowchart LR

A[Usuario se registra]
B[Compra producto]
C[Pago aprobado]
D[Pedido enviado]
E[Pedido entregado]

A --> B
B --> C
C --> D
D --> E
````
**La realidad de un negocio es un flujo continuo de eventos** .

---

## El problema de las arquitecturas tradicionales

Durante décadas las empresas usaron:
````
Aplicación
     |
     v
Base de Datos
````
Todo giraba alrededor de la base de datos.

La arquitectura clásica era:
````mermaid
flowchart TB

App1 --> DB[(Database)]
App2 --> DB
App3 --> DB
````

>**La base de datos era la fuente de la verdad.**

Pero ... ¿Qué ocurre cuando crece la empresa? Ahora aparecen:
- Sistema de pagos
- Sistema de inventario
- Sistema de logística
- Sistema de analítica
- Sistema antifraude
- Sistema de notificaciones

Todos necesitan saber cuando ocurre algo. Por ejemplo, cuando se crea una orden, el **OrderService** debe avisar a :
- InventoryService
- PaymentService
- AnalyticsService
- EmailService
- FraudService
- ShippingService

En este escenario, la solución ingenua es **llamadas directas**:
````mermaid
flowchart LR

OrderService --> InventoryService
OrderService --> PaymentService
OrderService --> AnalyticsService
OrderService --> EmailService
OrderService --> FraudService
OrderService --> ShippingService
````

Pero esto presenta diversos problemas:

1. **Acoplamiento extremo**: *OrderService* conoce a todos. Si agregamos otro sistema como *RecommendationService* debemos modificar *OrderService*. Es decir, cualquier cambio en un sistema rompe los demás.
2. **Fallos en cascada**: ¿Qué ocurre si EmailService cae? ¿Debe fallar la compra? Probablemente no, pero la llamada puede romper el flujo.
3. **Escalabilidad limitada**: Cada nueva integración aumenta complejidad:
    ````
       10 sistemas
       20 sistemas
       50 sistemas
       100 sistemas
    ````
    Se convierte en una telaraña.
4. **Imposibilidad de reprocesar histórico**: Los mensajes se pierden tras ser consumidos.
5. **Latencia alta**: Los datos tardan en llegar donde se necesitan.
6. **Pérdida de contexto**: No puedes reaccionar en tiempo real a lo que sucede.

---

## El problema real

En este escenario, el problema real es que **la información está atrapada dentro de cada sistema**. Lo que realmente necesitamos es **separar la producción de información de su consumo**.

Una analogía de esto es un canal de televisión. Imaginar una estación de televisión , la estación transmite, no le importa quién mira. Puede haber 1 espectador o 1 millón de espectadores. **La transmisión sigue siendo la misma**. 

> Kafka adopta exactamente esta filosofía. Kafka nace en LinkedIn en 2011 para resolver el problema de **la integración de datos a escala**, pero su diseño va mucho más allá: propone un nuevo paradigma: **event streaming**.

---

## Nace el Event Streaming

En lugar de esto:
````mermaid
flowchart LR

OrderService --> PaymentService
OrderService --> EmailService
OrderService --> AnalyticsService
````

Hacemos esto:
````mermaid
flowchart LR

OrderService --> EventStream

EventStream --> PaymentService
EventStream --> EmailService
EventStream --> AnalyticsService
EventStream --> FraudService
EventStream --> ShippingService
````

---

## Primera idea fundamental: El Event Stream

Un Event Stream es una secuencia ordenada de eventos que ocurren en el tiempo.
````
T1 -> UserRegistered
T2 -> UserLoggedIn
T3 -> ProductViewed
T4 -> ProductAddedToCart
T5 -> OrderCreated
T6 -> PaymentApproved
````

Aquí hay que observar algo importante:
- El tiempo ahora importa.
- El orden importa.
- La historia importa.

---

## Segunda idea fundamental: Los eventos son inmutables

Cuando ocurre algo como **OrderCreated**, no debería modificarse. Ocurrió. Ya es historia.
Una analogía común en este escenario son las transacciones bancarias. No se modifica una transacción bancaria antigua. Se agrega una nueva:
````
+100
-20
+50
````
La historia permanece intacta.

Precisamente, Kafka está construido sobre esta idea. Más adelante se verá que Kafka es esencialmente:
>**Un log distribuido, persistente e inmutable.**

No un sistema de colas tradicional.

---

## ¿Qué es un Log?

Este concepto es posiblemente el más importante de todo Kafka. Un log es simplemente:
````
Evento 1
Evento 2
Evento 3
Evento 4
Evento 5
````
Por ejemplo:
````
0 -> UserRegistered
1 -> UserLoggedIn
2 -> ProductViewed
3 -> ProductAddedToCart
4 -> OrderCreated
````
Cada evento tiene una posición que Kafka le llama **offset**.

---

## Resumen conceptos fundamentales

1. **Evento (Event)**: Un hecho inmutable que ocurrió en el pasado. No es una orden, es una notificación de algo que ya pasó. Ejemplo: "pedido_creado", "pago_recibido", "temperatura_sensor_56C". Contiene: clave (opcional), valor (payload), timestamp y metadatos.
2. **Stream**: Una secuencia continua, ordenada e infinita de eventos. Como un río de datos que fluye sin cesar.
3. **Plataforma de Event Streaming**: Un sistema central que permite **publicar, almacenar de forma durable y consumir streams de eventos** de manera desacoplada, escalable y tolerante a fallos. Kafka es el exponente máximo.

> **Principio fundamental**: En lugar de conectar sistemas entre sí, los sistemas se conectan a una plataforma central que actúa como el sistema nervioso de la empresa. La plataforma es la fuente de verdad.

````mermaid
flowchart LR

Producer --> EventStream
EventStream --> Consumer1
EventStream --> Consumer2
EventStream --> Consumer3
````

---

## Modelos mentales

1. No pensar en Kafka como un **Message Queue**. Pensar en Kafka como un **historial distribuido de eventos**.
2. Una base de datos responde ¿Cuál es el estado actual? Kafka responde **¿Cómo llegamos a este estado?**

Un ejemplo claro de esto es que en base de datos:
````
Balance = 130
````

En Kafka:
````
+100
-20
+50
````

---

## Ventajas del event streaming

| Ventaja         | Explicación                                          |
| --------------- | ---------------------------------------------------- |
| Desacoplamiento | Productores no conocen consumidores                  |
| Escalabilidad   | Nuevos consumidores aparecen sin afectar productores |
| Reprocesamiento | Se puede volver a leer la historia                   |
| Auditoría       | Todo queda registrado                                |
| Resiliencia     | Los consumidores pueden caer y recuperarse           |
| Tiempo Real     | Procesamiento continuo                               |

---

## Por qué LinkedIn creó Kafka
Kafka fue creado en LinkedIn. LinkedIn tenía un problema enorme. Muchos sistemas necesitaban consumir los mismos datos:

- Analítica
- Recomendaciones
- Métricas
- Búsquedas
- Notificaciones

Las arquitecturas tradicionales no escalaban. Necesitaban una especie de **Sistema Nervioso** Central que distribuyera eventos a toda la organización. Ese sistema terminó siendo Kafka.

---

## Arquitectura Interna (visión conceptual)

No entremos aún en componentes físicos. Piensa en tres roles lógicos:

- **Productores**: Aplicaciones que generan eventos y los envían a Kafka.
- **Kafka Cluster (la plataforma)**: Almacena los eventos de forma duradera, ordenada y los distribuye.
- **Consumidores**: Aplicaciones que leen los streams de eventos y reaccionan.

```mermaid
flowchart LR
    subgraph "Sistemas Fuente"
        P1[Servicio Pedidos]
        P2[Sensor IoT]
        P3[Clickstream Web]
    end
    P1 -->|publica eventos| K
    P2 -->|publica eventos| K
    P3 -->|publica eventos| K
    K[(Kafka Cluster\nCommit Log Distribuido)]
    K -->|lee stream| C1[Detección Fraude]
    K -->|lee stream| C2[Envío Notificaciones]
    K -->|lee stream| C3[Data Warehouse]
```

Kafka internamente guarda los eventos en un **commit log**. Un log de solo apendiceo, ordenado por tiempo de llegada, que nunca borra los datos al consumirlos. Esto es radical: los eventos son persistentes y **múltiples consumidores pueden leer el mismo stream a su propio ritmo**, incluso desde el principio de los tiempos.

*Nota*: Ese log se organiza en "topics" y "particiones", conceptos que exploraremos en profundidad en próximas lecciones. Hoy hay que quedarse con la idea del log ordenado e inmutable.

---

## Flujo paso a paso

1. Un productor construye un evento (payload + clave).
2. El productor lo envía a Kafka.
3. Kafka lo añade secuencialmente al log, asignándole un identificador único incremental conocido como **offset**.
4. Kafka confirma la escritura de forma durable (según configuración).
5. Un consumidor o un grupo de consumidores se suscribe al stream, solicita eventos desde un offset específico, los lee y los procesa.
6. El consumidor guarda su propia posición (offset) para saber hasta dónde ha leído. El evento sigue en Kafka para otros consumidores o reprocesamiento futuro.

---

## Ejemplo del mundo real

E‑commerce moderno: Un usuario realiza un pedido.

- Servicio de pedidos publica el evento OrderPlaced en Kafka. 
- El servicio de inventario (consumidor) lo recibe y separa stock. 
- El servicio de facturación (consumidor) genera la factura. 
- El motor de recomendaciones (consumidor) actualiza el perfil en tiempo real. 
- El almacén de datos (consumidor) lo ingesta para analítica con retención de años.

Todos los sistemas se mantienen independientes. Si mañana aparece un nuevo sistema de logística, simplemente se convierte en un nuevo consumidor y empieza a leer desde el offset inicial o actual. Sin tocar el código del productor ni de otros consumidores.

---

## Errores comunes

- **Pensar que Kafka es una cola de mensajes tradicional (como RabbitMQ)**. Kafka es un log distribuido donde los mensajes no se eliminan al consumirlos. Las colas tradicionales suelen ser “push”, Kafka es “pull”. Las colas tradicionales no permiten múltiples consumidores independientes sobre el mismo flujo sin duplicación exacta.

- **Confundir eventos con comandos**. Un evento dice “ocurrió X”, es un hecho. Un comando dice “haz Y”, es una instrucción. En event-driven architecture, los servicios reaccionan a eventos; no se dicen qué hacer.

- **Asumir que Kafka tiene conocimiento del contenido del payload**. Kafka trata los eventos como bytes opacos. La inteligencia está en productores y consumidores.

- **No dimensionar la diferencia entre procesamiento en tiempo real y batch**. Con Kafka cada evento se procesa en milisegundos, no en ventanas horarias.

---

## Diagrama de la idea central

````mermaid
sequenceDiagram
    participant Prod as Productor (Servicio Pedidos)
    participant K as Kafka Cluster (Log)
    participant Cons1 as Consumidor (Inventario)
    participant Cons2 as Consumidor (Facturación)

    Prod->>K: Publica evento OrderPlaced {id: 123, user: "A", items...}
    K->>Prod: ACK (offset 567)
    Cons1->>K: Poll eventos desde offset 566
    K->>Cons1: OrderPlaced offset 567
    Cons2->>K: Poll eventos desde offset 560
    K->>Cons2: OrderPlaced offset 567
    Note over Cons1,Cons2: Cada uno procesa a su ritmo, el evento sigue en Kafka
````

---

## Resumen

Kafka es una plataforma de streaming que implementa un log distribuido, ordenado y durable. Resuelve la integración de datos ofreciendo una única fuente de verdad de eventos en tiempo real, desacoplando a productores y consumidores. Los eventos son hechos inmutables; el log los almacena indefinidamente (según políticas de retención). Cada consumidor mantiene su propio puntero (offset) y puede reprocesar histórico desde cualquier punto. Esto habilita un sistema nervioso empresarial, escalable, tolerante a fallos y centrado en los eventos reales del negocio.