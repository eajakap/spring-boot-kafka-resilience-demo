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
- **Pricing** – `GET /api/prices/{cusip}` calls a separate HTTP pricing service using Resilience4j retry, circuit breaker, and bulkhead, with an in-memory last-known-price fallback.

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
Dockerfile · docker-compose.yml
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
The bulkhead permits 20 concurrent calls and rejects excess calls immediately.
Pricing uses a 1-second connection timeout and a 2-second read timeout.

After retries or a rejected call, the fallback returns the last successfully
fetched price for that CUSIP if available; otherwise it throws
`PriceUnavailableException`. HTTP 4xx is rethrown rather than masked. The
cache is process-local, has no expiry, and is lost on restart, so a fallback
price can be stale. The application does not include the upstream pricing
service; configure `app.pricing.base-url` or `PRICING_BASE_URL` to point to one
implementing `GET /prices/{cusip}`.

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
explicitly opened breaker. It does not currently test bulkhead saturation,
slow-call thresholds, or automatic half-open transitions.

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

### Test the pricing API with curl

The app is an HTTP **client** of a separate pricing service; Compose does not
start that service. The following local mock lets you switch its behavior and
observe each upstream request. It requires Python 3.9+ and uses only its standard
library. Run this in a dedicated **PowerShell** terminal:

```powershell
@'
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

state = {"mode": "ok", "calls": 0}
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        with lock:
            if self.path.startswith("/__mode/"):
                mode = self.path.removeprefix("/__mode/")
                if mode not in ("ok", "flaky", "down", "notfound"):
                    self.send_error(400)
                    return
                state.update(mode=mode, calls=0)
                status, body = 200, {"mode": mode}
            elif self.path.startswith("/prices/"):
                state["calls"] += 1
                mode, calls = state["mode"], state["calls"]
                if mode == "down" or (mode == "flaky" and calls == 1):
                    status, body = 503, {"error": "temporarily unavailable"}
                elif mode == "notfound":
                    status, body = 404, {"error": "unknown CUSIP"}
                else:
                    status, body = 200, {
                        "cusip": self.path.removeprefix("/prices/"),
                        "price": 101.25,
                        "asOf": "2026-01-01T00:00:00Z",
                    }
            else:
                status, body = 404, {"error": "unknown route"}
        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

ThreadingHTTPServer(("127.0.0.1", 8081), Handler).serve_forever()
'@ | python -
```

In another terminal, start Kafka and run the app **on the host** using
Option B above. The default `app.pricing.base-url` is `http://localhost:8081`,
so it reaches the mock. The mock logs each upstream request in its own terminal.
Use `curl.exe` in PowerShell to avoid the `curl` alias on Windows.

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
   `/prices/RETRY0001` (503, then 200).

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
   minimum of 10 measured calls. Once it opens, further requests return from
   fallback without a corresponding mock request.

5. **Recovery:** Switch the mock back to success, wait at least 30 seconds from
   when the breaker opened, and make three requests:

   ```powershell
   curl.exe -s http://localhost:8081/__mode/ok
   Start-Sleep -Seconds 30
   1..3 | ForEach-Object { curl.exe -i http://localhost:8080/api/prices/TEST00001 }
   ```

   The next call can transition the breaker to half-open; successful probes
   reach the mock and allow it to close. Requests made before the wait expires
   still use fallback. Breaker state is not exposed as a dedicated actuator
   endpoint in the current configuration, so use mock logs and application
   warnings as observations; use the unit tests for deterministic assertions.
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
```bash
docker compose down -v
```
