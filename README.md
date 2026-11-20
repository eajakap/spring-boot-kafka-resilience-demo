# kafka-demo — Spring Boot 3.0 + Kafka producer/consumer

Java 17 · Spring Boot 3.0.13 · Spring for Apache Kafka 3.0 · Maven · Docker

## What it does

```
POST /api/orders ──> OrderProducer ──> [orders topic, 3 partitions] ──> OrderConsumer (@KafkaListener, concurrency 3)
                                                                            │ fails after 3 retries
                                                                            └──> [orders.DLT] ──> DLT listener
```

- **Producer** – `KafkaTemplate<String, OrderEvent>`, JSON values, keyed by `orderId` (per-order ordering), `acks=all` + idempotence.
- **Producer resilience** – Resilience4j retries transient Kafka failures up to 3 total attempts, 1 second apart. A circuit breaker counts each attempt and opens after at least 5 calls when 50% or more of the last 10 calls fail; after 30 seconds it allows test calls. Open circuits fail immediately. Configure these settings under `app.resilience.producer` in `application.yml`.
- **Consumer** – `@KafkaListener` with `ErrorHandlingDeserializer` (poison-pill safe) and a `DefaultErrorHandler` that retries 3× then dead-letters to `orders.DLT`.
- Orders with `quantity > 1000` throw in the consumer to demo the retry → DLT path.

The HTTP request waits for the final Kafka send result, including retries, so broker outages can make requests slow. Kafka also performs its own producer retries. An application-level retry after an ambiguous failure can publish a duplicate even with Kafka producer idempotence enabled; consumers should deduplicate by `orderId` when duplicates matter. Non-transient failures are not retried, and failed publishes are returned as errors rather than accepted.

## Project layout

```
src/main/java/com/example/kafkademo
├── KafkaDemoApplication.java
├── config/KafkaTopicConfig.java          # orders + orders.DLT topics
├── config/KafkaErrorHandlingConfig.java  # retry + dead-letter
├── controller/OrderController.java       # REST: publish + view consumed
├── producer/OrderProducer.java
├── consumer/OrderConsumer.java
└── model/OrderEvent.java                 # record, bean-validated
src/test/java/.../KafkaDemoIntegrationTest.java   # Testcontainers Kafka
Dockerfile · docker-compose.yml
```

## Run

### Option A — everything in Docker
```bash
docker compose up --build -d
```
| Service  | URL                   |
|----------|-----------------------|
| App      | http://localhost:8080 |
| Kafka UI | http://localhost:8090 |
| Kafka    | localhost:9092        |

### Option B — Kafka in Docker, app from IDE / Maven
```bash
docker compose up -d kafka kafka-ui
mvn spring-boot:run
```

### Debug the app running in Docker from IntelliJ
If the full Compose stack is already running, stop it first with `docker compose down` so its app container does not compete with the debug instance. Then start Kafka and Kafka UI and run the app container with the JVM debug agent enabled:
```bash
docker compose up -d kafka kafka-ui
docker compose stop app
docker compose rm -f app
docker compose run --build --rm -p 8080:8080 -p 5005:5005 \
  -e "JAVA_TOOL_OPTIONS=-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005" app
```
The app listens for a debugger on host port `5005`; its normal HTTP port remains `8080`. The command stays attached to the app container and shows its logs. Keep it running while debugging. `suspend=n` lets the app start before IntelliJ attaches; use `suspend=y` instead if you want startup paused until the debugger connects.

In IntelliJ, open **Run | Edit Configurations**, add a **Remote JVM Debug** configuration, and set:

| Setting | Value |
|---------|-------|
| Host | `localhost` |
| Port | `5005` |

Set breakpoints, then click **Debug** for that configuration. Send requests to `http://localhost:8080` while it is attached. Stop the debug session with **Stop** in IntelliJ and stop the app with `Ctrl+C` in the terminal. The debugger port grants code-level access to the JVM; expose it only on a trusted local machine/network.

### Browse Kafka in Kafka UI
With the Compose services running, open **http://localhost:8090**. Select the `local` cluster, then:

- Choose **Topics** and open `orders` to inspect its partitions and messages. Use the messages view to browse records; publishing an order through `POST http://localhost:8080/api/orders` will add one.
- Open `orders.DLT` to inspect messages that failed processing and were dead-lettered.
- Choose **Consumer Groups** and open `order-consumer-group` to inspect the app's consumer status and offsets.

The app creates the `orders` and `orders.DLT` topics when it starts.

## Try it
```bash
# Publish
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c-1","product":"Laptop","quantity":2,"price":1299.99}'
# -> {"orderId":"…","topic":"orders","partition":1,"offset":0}

# See what the consumer processed
curl -s localhost:8080/api/orders/consumed

# Trigger retry + dead-letter (watch logs / orders.DLT in Kafka UI)
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c-1","product":"Bulk","quantity":5000,"price":1}'

docker compose logs -f app
```

## Test
Requires a running Docker daemon — Testcontainers starts a real Kafka broker:
```bash
mvn test
```
Covers: REST publish → Kafka → listener round-trip, and request validation (400).

> Testcontainers is pinned to 1.21.4 because Docker Engine 29+ rejects the older
> Docker API versions that earlier Testcontainers releases use. If you're on an older
> Docker Desktop and see resolution issues, 1.19.x also works.

## Teardown
```bash
docker compose down -v
```
