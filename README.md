# kafka-demo — Spring Boot 3.0 + Kafka producer/consumer

Java 17 · Spring Boot 3.0.13 · Spring for Apache Kafka 3.0 · Maven · Docker

## What it does

```
POST /api/orders ──> OrderProducer ──> [orders topic, 3 partitions] ──> OrderConsumer (@KafkaListener, concurrency 3)
                                                                            │ fails after 3 retries
                                                                            └──> [orders.DLT] ──> DLT listener

GET /api/prices/{cusip} ──> PricingService ──> Retry ──> CircuitBreaker ──> Bulkhead ──> external pricing service
                                  └──> last-known-price cache fallback on failure
```

- **Producer** – `KafkaTemplate<String, OrderEvent>`, JSON values, keyed by `orderId` (per-order ordering), `acks=all` + idempotence.
- **Producer resilience** – Resilience4j retries transient Kafka failures up to 3 total attempts, 1 second apart. A circuit breaker counts each attempt and opens after at least 5 calls when 50% or more of the last 10 calls fail; after 30 seconds it allows test calls. Open circuits fail immediately. Configure these settings under `app.resilience.producer` in `application.yml`.
- **Consumer** – `@KafkaListener` with `ErrorHandlingDeserializer` (poison-pill safe) and a `DefaultErrorHandler` that retries 3× then dead-letters to `orders.DLT`.
- Orders with `quantity > 1000` throw in the consumer to demo the retry → DLT path.
- **Pricing** – `GET /api/prices/{cusip}` retrieves a quote from a separate HTTP pricing service using Resilience4j retry, circuit breaker, and bulkhead. On failure it returns the last successfully cached price, or HTTP 503 when no price is cached; HTTP 4xx responses are not masked by the cache.

The HTTP request waits for the final Kafka send result, including retries, so broker outages can make requests slow. Kafka also performs its own producer retries. An application-level retry after an ambiguous failure can publish a duplicate even with Kafka producer idempotence enabled; consumers should deduplicate by `orderId` when duplicates matter. Non-transient failures are not retried, and failed publishes are returned as errors rather than accepted.

## Project layout

```
src/main/java/com/example/kafkademo
├── KafkaDemoApplication.java
├── config/KafkaTopicConfig.java          # orders + orders.DLT topics
├── config/KafkaErrorHandlingConfig.java  # retry + dead-letter
├── config/ProducerResilienceConfig.java  # Kafka producer retry + circuit breaker
├── config/PricingClientConfig.java      # pricing HTTP timeouts
├── controller/OrderController.java       # REST: publish + view consumed
├── controller/PriceController.java       # REST: look up a price
├── producer/OrderProducer.java
├── consumer/OrderConsumer.java
├── pricing/                              # HTTP client, service and cache
└── model/                                # OrderEvent and Price records
src/test/java/.../KafkaDemoIntegrationTest.java   # Testcontainers Kafka
src/test/java/.../OrderFlowTest.java              # Embedded Kafka
src/test/java/.../producer/OrderProducerTest.java # producer resilience
src/test/java/.../pricing/PricingServiceTest.java # pricing resilience
docker/Dockerfile · docker/docker-compose.yml · k8s/ (reserved for manifests)
```

## Design and resilience

The order and pricing paths are independent: publishing an order does not call
the pricing service.

```text
POST /api/orders
  -> OrderProducer -> Retry -> CircuitBreaker -> KafkaTemplate -> orders
                                                               -> OrderConsumer
                                                               -> orders.DLT on failure

GET /api/prices/{cusip}
  -> PricingService proxy -> Retry -> CircuitBreaker -> Bulkhead -> PricingClient
                                                                    -> HTTP pricing service
                            -> last-known-price fallback on final failure
```

### Kafka producer

`ProducerResilienceConfig` creates Resilience4j beans explicitly from
`app.resilience.producer` properties. `OrderProducer` decorates the Kafka
send's completion stage, so both synchronous and asynchronous send failures
are handled. Retry is outside the breaker: **each attempt** is measured by the
breaker, and an open breaker stops further attempts. There is no producer
bulkhead or fallback; failures propagate to the HTTP caller.

| Property | Value | Effect |
|----------|-------|--------|
| `retry.max-attempts` | 3 | Initial attempt plus up to two retries |
| `retry.wait-duration` | 1s | Fixed delay between retries |
| `circuit-breaker.sliding-window-size` | 10 | Number of recent calls considered |
| `circuit-breaker.minimum-number-of-calls` | 5 | Calls needed before evaluating rates |
| `circuit-breaker.failure-rate-threshold` | 50 | Opens at 50% failures |
| `circuit-breaker.slow-call-duration-threshold` | 5s | Calls longer than this are slow |
| `circuit-breaker.slow-call-rate-threshold` | 50 | Opens at 50% slow calls |
| `circuit-breaker.wait-duration-in-open-state` | 30s | Wait before a subsequent call can probe recovery |
| `circuit-breaker.permitted-number-of-calls-in-half-open-state` | 3 | Maximum recovery probes |

Only Kafka `RetriableException`s, including wrapped causes, are retried and
counted as breaker failures; other exceptions are ignored by the breaker.
The YAML also contains `retry.enable-exponential-backoff`, but the manually
created producer retry does **not** read it: the current delay remains fixed.
The slow-call duration includes Kafka's own internal producer retries.

The consumer's three retries and DLT are Spring Kafka error handling, not
Resilience4j. They occur after Kafka accepts the message; a successful POST
does not mean the consumer has processed it successfully.

### Pricing service

`PricingService` is a Spring bean called through its proxy. Its annotations
use the `pricing` instance configured under `resilience4j` in
`application.yml` (Spring Boot integration and AOP provide the aspects).
Retry wraps the circuit breaker, which wraps a semaphore bulkhead. Each retry
attempt is therefore measured separately and acquires its own bulkhead permit.
Calling the method directly without the Spring proxy bypasses these aspects.

The pricing retry makes up to three attempts for I/O timeouts and HTTP 5xx,
with exponential delays of 200 ms then 400 ms. The breaker evaluates a
20-call window after at least 10 calls, opens at 50% failed or slow calls
(a slow call exceeds 3 seconds), waits 30 seconds, and permits three half-open
probes. HTTP 4xx responses are ignored by the breaker and are not retried.
The bulkhead permits 20 concurrent calls and rejects excess calls immediately,
logging `Pricing call rejected by bulkhead: concurrency limit reached`.
Pricing uses a 1-second connection timeout and a 2-second read timeout.

After retries or a rejected call, the fallback returns the last successfully
fetched price for that CUSIP if available; otherwise it throws
`PriceUnavailableException`. HTTP 4xx is rethrown rather than masked. The
cache is process-local, has no expiry, and is lost on restart, so a fallback
price can be stale. The application does not include the upstream pricing
service; configure `app.pricing.base-url` or `PRICING_BASE_URL` to point to one
implementing `GET /prices/{cusip}`.

## Run

The default `application.yml` disables Kafka: no order producer, listeners,
or topics are created, and valid requests to `POST /api/orders` and
`GET /api/orders/consumed` return HTTP 503. Pricing remains available and
still requires the external pricing service. To run this mode locally:

```bash
mvn spring-boot:run
```

The `docker` profile in `application-docker.yml` enables Kafka and defaults
to `kafka:29092`, the broker address inside the Compose network. The Docker
image and Compose app service activate this profile.

All Compose commands below run from the project root and use
`docker\docker-compose.yml`. The `k8s` directory is reserved for Kubernetes
manifests; none are provided yet.

### Option A — everything in Docker
```powershell
docker compose -f docker\docker-compose.yml up --build -d
```
| Service  | URL                   |
|----------|-----------------------|
| App      | http://localhost:8080 |
| Kafka UI | http://localhost:8090 |
| Kafka    | localhost:9092        |

### Option B — Kafka in Docker, app from IDE / Maven
```powershell
docker compose -f docker\docker-compose.yml up -d kafka kafka-ui
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
mvn spring-boot:run -Dspring-boot.run.profiles=docker
```
In the IDE, select the `docker` Spring profile and set the same environment variable.
The host must use `localhost:9092`; `kafka:29092` resolves inside the Compose
network. The `KAFKA_BOOTSTRAP_SERVERS` variable can override the address.

### Debug the app running in Docker from IntelliJ
If the full Compose stack is already running, stop its app container before
starting the debug instance. Then start Kafka and Kafka UI and run the app
container with the JVM debug agent enabled:
```powershell
docker compose -f docker\docker-compose.yml up -d kafka kafka-ui
docker compose -f docker\docker-compose.yml stop app
docker compose -f docker\docker-compose.yml rm -f app
docker compose -f docker\docker-compose.yml run --build --rm -p 8080:8080 -p 127.0.0.1:5005:5005 `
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

docker compose -f 'docker\docker-compose.yml' logs -f app
```

### Exercise order and pricing APIs over time

With Kafka, the application and the pricing mock running (see the pricing
mock instructions below), send requests to both application APIs for 30 seconds:

```powershell
python .\scripts\test-order-price-apis.py 30
```

In IntelliJ, create a Python run configuration for
`scripts\test-order-price-apis.py` and enter `30` in **Parameters**. The script sends
one sample order and one price request per second by default, using independent
threads. Use `--interval 2`, `--base-url http://localhost:8080`, `--cusip TEST123`,
or `--timeout 10` to override the interval, application URL, CUSIP, or per-request
timeout. Times are in seconds. Requests started before the duration expires can
finish afterwards; slow calls reduce the request rate. Each POST creates an
order. The script prints responses and a summary and exits nonzero if any
request fails. It checks HTTP statuses, but does not verify consumer processing
or the pricing resilience scenarios below.

## Test
Run the full suite with a running Docker daemon for the Testcontainers test:
```bash
mvn test
```
The following targeted tests do not require Docker:

```bash
# Direct producer retry and circuit-breaker tests (mocked KafkaTemplate)
mvn -Dtest=OrderProducerTest test

# Pricing retry, circuit-breaker and fallback tests (Spring proxy, mocked client)
mvn -Dtest=PricingServiceTest test

# Real producer send to an embedded broker
mvn -Dtest=OrderFlowTest test
```

`OrderProducerTest` checks synchronous and asynchronous transient failures,
retry exhaustion, non-transient failures, an open breaker and a manually
transitioned half-open breaker. It uses a short retry delay and a smaller
breaker window than production. `PricingServiceTest` exercises the real AOP
aspects with a mocked pricing client: retries and cache population, exhausted
retries and cached fallback, missing-cache failure, 4xx handling, and an
explicitly opened breaker, and bulkhead rejection when all permits are in use.
It does not currently test slow-call thresholds or automatic half-open transitions.

`KafkaDemoIntegrationTest` uses Testcontainers to test the REST-to-consumer
round trip and request validation. `OrderFlowTest` uses Embedded Kafka to
check a producer send. Neither integration test simulates broker outages or
proves that the breaker opens.

### Exercise resilience manually

For the consumer retry/DLT path, submit the bulk order in **Try it** and
inspect the application logs or `orders.DLT` in Kafka UI. This does not trigger
the producer's Resilience4j retry.

Stopping Kafka can exercise a real producer outage, but it is not a quick or
deterministic circuit-breaker test: Kafka's own retries and timeouts run before
an attempt completes, and not every failure is classified as retriable.
Use `OrderProducerTest` for repeatable assertions.

### Test pricing resilience with Python

The app is an HTTP **client** of a separate pricing service; Compose does not
start that service. The repository includes a local Python mock and a Python
script that runs the scenarios below. They require Python 3.9+, Java, and
Maven. Kafka is not required for these pricing-only scenarios.

1. From the project root, start the mock in a dedicated terminal:

   ```powershell
   python .\scripts\pricing-mock.py
   ```

2. In a second terminal, run the app **on the host** with the default
   Kafka-disabled configuration:

   ```powershell
   mvn spring-boot:run
   ```

   The default pricing URL, `http://localhost:8081`, points to the mock.
   Start with a freshly restarted app so previous breaker activity does not
   influence the test.

3. In a third terminal, run the automated resilience scenarios:

   ```powershell
   python .\scripts\test-pricing-api.py
   ```

   The Python script checks successful calls, retries, 4xx handling, cached and
   uncached failures, an open breaker, and three recovery calls. It reports
   `PASS` per scenario and fails on unexpected responses. It waits 31 seconds
   for the default breaker open period and expects the default retry and breaker
   settings. Re-running it requires restarting the app to reset breaker state.

   For custom ports, use `python .\scripts\pricing-mock.py --port 8082`,
   set `PRICING_BASE_URL=http://localhost:8082` before starting the app, and
   run `python .\scripts\test-pricing-api.py --mock-url http://localhost:8082`.
   `--app-url` changes the app URL and `--open-wait-seconds` changes the recovery
   wait if the breaker configuration was changed.

   In IntelliJ, create a Python run configuration for
   `scripts\test-pricing-api.py` and enter any options in **Parameters**.

   To demonstrate bulkhead saturation separately, restart the application
   and the mock (so it includes the `slow` mode), stop other test traffic,
   then run:

   ```powershell
   python .\scripts\test-pricing-api.py --bulkhead
   ```

   The script sends 32 concurrent requests with unique CUSIPs. The mock holds
   upstream calls for 1.5 seconds, below the default 2-second read timeout.
   With the default limit of 20, the script expects 20 successful responses,
   12 HTTP 503 responses, and a peak of 20 concurrent upstream calls.
   Watch the application console for `Pricing call rejected by bulkhead`.
   It resets the mock to `ok` afterward; the breaker may open during the test,
   so restart the application before subsequent resilience scenarios. This
   scenario expects the default bulkhead and timeout settings.

To explore manually instead, use the commands below. The mock logs upstream
requests in its terminal; `GET /__stats` returns the mode and request count.
Setting a mode resets that count. Use `curl.exe` in PowerShell to avoid the
`curl` alias on Windows.

1. **Success and cache:** Fetch the same CUSIP through the application:

   ```powershell
   curl.exe -i http://localhost:8080/api/prices/TEST00001
   ```

   Expect HTTP 200 and JSON containing `cusip`, `price`, and `asOf`. The
   successful response is cached in the app.

2. **Retry:** Switch the mock to fail the first call, then succeed:

   ```powershell
   curl.exe -s http://localhost:8081/__mode/flaky
   curl.exe -i http://localhost:8080/api/prices/RETRY0001
   ```

   The application returns HTTP 200; the mock logs two requests for
   `/prices/RETRY0001` (503, then 200). The application logs a warning
   beginning `Pricing retry attempt 1 after` with the failure that triggered
   the retry.

3. **4xx handling:** Before opening the breaker, configure the mock to return
   404 and request the already cached CUSIP:

   ```powershell
   curl.exe -s http://localhost:8081/__mode/notfound
   curl.exe -i http://localhost:8080/api/prices/TEST00001
   ```

   The mock logs one upstream request. The application fails the request
   rather than retrying or returning the cached price. It does not currently
   map the downstream 404 to a specific API status.

4. **Fallback and open breaker:** Make the mock return 503:

   ```powershell
   curl.exe -s http://localhost:8081/__mode/down
   curl.exe -i http://localhost:8080/api/prices/TEST00001
   curl.exe -i http://localhost:8080/api/prices/UNCACHED1
   ```

   For `TEST00001`, expect HTTP 200 with the cached price and an application
   warning about serving the last known price. `UNCACHED1` returns HTTP 503
   because it has no cached price. Initially, the mock logs up to three
   attempts per request; if the breaker opens during retries, fewer may reach
   the mock. Repeat requests while the mock is down to exceed the breaker's
   minimum of 10 measured calls. The application logs the circuit breaker
   transition to `OPEN` and logs rejected calls. Once it opens, further
   requests return from fallback without a corresponding mock request.

5. **Recovery:** Switch the mock back to success, wait at least 30 seconds from
   when the breaker opened, and make three requests:

   ```powershell
   curl.exe -s http://localhost:8081/__mode/ok
   Start-Sleep -Seconds 30
   1..3 | ForEach-Object { curl.exe -i http://localhost:8080/api/prices/TEST00001 }
   ```

   The next call can transition the breaker to half-open; successful probes
   reach the mock and allow it to close. Requests made before the wait expires
   still use fallback. The application logs transitions to `HALF_OPEN` and
   `CLOSED`; use the unit tests for deterministic assertions.
   Restarting the app resets the breaker **and** clears the in-memory cache.

Stop the mock with `Ctrl+C`. If the app runs in Docker instead, its
`localhost` is the container itself. On Docker Desktop, make the mock listen
on an address reachable from the container, such as `0.0.0.0`, and start the
app with `PRICING_BASE_URL=http://host.docker.internal:8081`. Binding on all
interfaces exposes this unauthenticated mock to your network; use a trusted
environment and stop it afterward.

### Other pricing test approaches

- **Postman or IntelliJ HTTP Client:** Send the same GET requests to the mock
  mode endpoints and `http://localhost:8080/api/prices/{cusip}`. Inspect the
  response status and body, mock request logs, and application warnings.
- **Automated:** `mvn -Dtest=PricingServiceTest test` exercises the Spring
  resilience aspects with a mocked client. It verifies retries, cache fallback,
  4xx handling, and an explicitly opened breaker without an HTTP server.
- **Bulkhead/load testing:** Use a controlled upstream that holds requests open
  and send more than 20 concurrent requests with a load-testing tool. The
  bulkhead rejects excess calls immediately; the API may return a cached price
  or a 503 depending on cache contents. The mock above responds immediately
  and is not suitable for reliably saturating the bulkhead.

> Testcontainers is pinned to 1.21.4 because Docker Engine 29+ rejects the older
> Docker API versions that earlier Testcontainers releases use. If you're on an older
> Docker Desktop and see resolution issues, 1.19.x also works.

## Teardown
```powershell
docker compose -f docker\docker-compose.yml down -v
```
