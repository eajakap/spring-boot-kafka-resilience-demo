# Repository instructions

## Build and test

Java 17, Spring Boot 3.0 and Maven are required. Run commands from the
repository root:

```shell
mvn -DskipTests package
mvn test
mvn "-Dtest=PricingServiceTest" test
mvn "-Dtest=PricingServiceTest#retriesTransientFailureAndCachesResult" test
mvn "-Dtest=OrderProducerTest,OrderFlowTest" test
```

The full suite includes `KafkaDemoIntegrationTest`, which needs a running Docker
daemon for Testcontainers. `OrderFlowTest` uses embedded Kafka; the producer
and pricing resilience tests use mocked dependencies and do not need Docker.

For manual API tests, start Kafka with `docker compose -f docker\docker-compose.yml up -d kafka`,
run the application with the `docker` profile and `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`,
and start the external pricing mock
with `python scripts/pricing-mock.py` on the host. Run
`python scripts/test-pricing-api.py` against a freshly restarted application;
it changes the mock's mode, exercises resilience, and waits 31 seconds for
breaker recovery. `python scripts/test-order-price-apis.py 30` repeatedly
sends both API requests; it creates real orders and checks HTTP statuses, not
consumer processing. See README for options and prerequisites.

## System design and data flow

The application is a single Spring Boot process with two independent REST
paths, a Kafka broker, and an external HTTP pricing service. Kafka decouples
order publication from processing; the pricing service is not involved in
order creation. The pricing mock is a separate process, not part of Compose.

```text
POST /api/orders
  -> OrderController -> OrderProducer -> Kafka orders
  -> OrderConsumer -> in-memory processed orders
                   -> orders.DLT -> DLT listener on processing failure
GET /api/orders/consumed -> OrderConsumer's in-memory processed orders

GET /api/prices/{cusip}
  -> PriceController -> proxied PricingService -> PricingClient
  -> GET /prices/{cusip} on external pricing service
  -> process-local last-known-price cache on eligible failure
```

`OrderEvent` is both the validated REST request and Kafka JSON payload.
`OrderController` creates the published event with an ID and server timestamp;
the consumer and DLT listener operate after broker acknowledgement. Topic and
consumer configuration in `application-docker.yml`, `KafkaTopicConfig`, and
`KafkaErrorHandlingConfig` must remain compatible with that shared event and
the DLT listener. `GET /api/orders/consumed` exposes only the current
application instance's successfully processed events.

Pricing's upstream path differs from the application's public path:
`PricingClient` calls `/prices/{cusip}` using the root URI and timeouts set by
`PricingClientConfig`. The Python pricing mock implements this upstream API
and mode/statistics endpoints; the pricing test script controls those modes
while calling the application's public endpoint.

## Architecture and invariants

- Order and pricing flows are independent. `POST /api/orders` validates an
  `OrderEvent`, generates an ID if absent, sets the creation timestamp, waits
  for the Kafka send, then returns 202 and broker metadata. The producer uses
  `orderId` as the Kafka key; a successful POST is not proof of consumption.
- Producer resilience is configured programmatically in
  `ProducerResilienceConfig` and decorates asynchronous sends as
  Retry(CircuitBreaker(send)). Each attempt counts toward the breaker; only
  Kafka `RetriableException` causes are retried and recorded as failures.
  Producer retry delay is fixed: the YAML exponential-backoff flag is not read.
  Kafka's idempotence does not eliminate duplicates from application retries
  after ambiguous failures.
- Consumer retry and dead-lettering are separate from producer resilience.
  `DefaultErrorHandler` retries failures three times at one-second intervals,
  then publishes to `<topic>.DLT` on the original partition. Keep source and
  DLT partition counts aligned. Quantity above 1000 deliberately fails
  processing; consumed orders are held only in per-process memory.
- `GET /api/prices/{cusip}` calls a separate HTTP service via
  `PricingService`. Its Spring AOP aspects nest as
  Retry(CircuitBreaker(Bulkhead(call))); invoke it through the Spring proxy,
  including in resilience tests. The outer retry fallback returns the last
  successfully cached price, or HTTP 503 if none exists; downstream HTTP 4xx
  is rethrown rather than retried or masked. The cache is process-local and
  has no expiry.
- `application.yml` configures producer resilience separately under
  `app.resilience.producer` and annotation-driven pricing resilience under
  `resilience4j.*.instances.pricing`. Preserve the distinction when changing
  policies or tests. See `docs/order-flow.md` and `docs/pricing-resilience.md`
  for detailed flows.
- Compose uses `kafka:29092` for container clients and `localhost:9092` for
  host clients. It does not start the pricing service. `PRICING_BASE_URL`
  defaults to `http://localhost:8081` from the application's network
  namespace; containerized apps need an address reachable from the container.
