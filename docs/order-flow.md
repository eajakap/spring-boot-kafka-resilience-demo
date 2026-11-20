# Order flow

Orders go through two independent halves that only share the Kafka topic:

1. **Publish**: `POST /api/orders` → `OrderProducer`, protected by a programmatic Resilience4j
   Retry and CircuitBreaker (`ProducerResilienceConfig`).
2. **Consume**: `OrderConsumer` on `orders`, with `DefaultErrorHandler` retries and a dead-letter
   topic (`KafkaErrorHandlingConfig`).

## 1. Publish

```mermaid
sequenceDiagram
    autonumber
    actor Caller
    participant OC as OrderController
    participant OP as OrderProducer
    participant R as Retry orderProducer<br/>(3 attempts, 1s fixed wait,<br/>runs on producerRetryScheduler)
    participant CB as CircuitBreaker orderProducer
    participant KT as KafkaTemplate<br/>(acks=all, idempotent)
    participant K as Kafka orders<br/>(3 partitions)

    Caller->>OC: POST /api/orders (JSON)
    alt Validation fails (@NotBlank / @Positive)
        OC-->>Caller: 400 Bad Request
    else Valid
        OC->>OC: orderId = request.orderId or random UUID<br/>createdAt = now
        OC->>OP: send(event)
        OP->>R: decorated send
        Note over OC: blocks on future.get()

        alt Circuit OPEN
            R->>CB: attempt
            CB-->>R: CallNotPermittedException
            Note over R: not a Kafka RetriableException, so no retry
        else Circuit CLOSED / HALF_OPEN
            loop up to 3 attempts
                R->>CB: attempt
                CB->>KT: send(orders, key=orderId, event)
                Note over KT: synchronous throws are turned into a failed future
                KT->>K: produce (key picks the partition, so ordering per order)
                alt Ack received
                    K-->>KT: RecordMetadata (partition, offset)
                    KT-->>R: SendResult ✅ (CB records success)
                else Kafka RetriableException in cause chain (e.g. TimeoutException)
                    K-->>KT: transient error
                    KT-->>R: failure (CB records it, Retry waits 1s and tries again)
                else Non-retriable error (e.g. SerializationException)
                    KT-->>R: failure (ignored by CB, not retried)
                end
            end
        end

        R-->>OP: CompletableFuture completes
        alt Success
            OP->>OP: log INFO "Published order ... -> topic-partition@offset"
            OP-->>OC: SendResult
            OC-->>Caller: 202 Accepted {orderId, topic, partition, offset}
        else Failure
            OP->>OP: log ERROR "Failed to publish order ..."
            OP-->>OC: ExecutionException
            OC-->>Caller: 500 Internal Server Error
        end
    end
```

## 2. Consume

```mermaid
sequenceDiagram
    autonumber
    participant K as Kafka orders
    participant L as Listener container<br/>(group order-consumer-group,<br/>concurrency 3)
    participant D as ErrorHandlingDeserializer<br/>(delegates to JsonDeserializer)
    participant C as OrderConsumer.consume
    participant EH as DefaultErrorHandler<br/>(FixedBackOff 1s x 3 retries)
    participant DLPR as DeadLetterPublishingRecoverer
    participant DLT as Kafka orders.DLT<br/>(3 partitions)
    participant DC as OrderConsumer.consumeDlt<br/>(group order-consumer-group-dlt)
    actor Client

    K->>L: poll records (one partition per consumer thread)
    L->>D: deserialize value
    alt Poison pill (bad JSON)
        D-->>L: DeserializationException (captured, not thrown in a loop)
        L->>EH: handle failure
        Note over EH: DeserializationException is non-retryable by default
        EH->>DLPR: recover immediately
    else Valid OrderEvent
        D-->>L: OrderEvent
        L->>C: consume(record)
        alt quantity <= 1000
            C->>C: received.add(event)
            C-->>L: ✅ offset committed
        else quantity > 1000
            C-->>L: IllegalArgumentException
            L->>EH: handle failure
            loop 3 retries, 1s apart (4 deliveries in total)
                EH->>C: redeliver record
                C-->>EH: IllegalArgumentException
            end
            EH->>DLPR: retries used up
        end
    end

    opt Record was recovered
        DLPR->>DLT: publish to orders.DLT, same partition number<br/>(adds exception headers)
        EH-->>L: offset committed, partition moves on
        DLT->>DC: consumeDlt(record)
        DC->>DC: log WARN "Dead-lettered order {key}"
    end

    Client->>C: GET /api/orders/consumed (via OrderController)
    C-->>Client: copy of received events
```

## Notes

- **Two different retry mechanisms.** The producer retries with Resilience4j, only on Kafka
  `RetriableException`s, and only those count against the circuit breaker. The consumer retries with
  Spring Kafka's `DefaultErrorHandler`, on any listener exception except the default non-retryable
  ones such as `DeserializationException`.
- **`POST /api/orders` blocks** until the send finishes or fails. In the worst case that's 3 attempts
  plus two 1s waits, and each attempt can take up to the producer's own `delivery.timeout.ms`.
- **`app.resilience.producer.retry.enable-exponential-backoff` isn't used.** `ProducerResilienceConfig`
  never reads it, so the producer retry always waits a fixed 1s.
- **The DLT has the same number of partitions as `orders`** (3) because `DeadLetterPublishingRecoverer`
  writes to the same partition number as the source record.
- **`received` is in-memory demo state.** It's lost on restart and is per instance.
