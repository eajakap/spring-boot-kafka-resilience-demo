# Pricing call resilience

Flow for `GET /api/prices/{cusip}` through `PricingService.getPrice`, which is annotated with
`@Retry` (with the fallback), `@CircuitBreaker` and `@Bulkhead`, all using the instance name `pricing`.

```mermaid
sequenceDiagram
    autonumber
    actor Caller
    participant PC as PriceController
    participant R as Retry aspect<br/>(fallback = cachedPrice)
    participant CB as CircuitBreaker aspect
    participant BH as Bulkhead aspect<br/>(max 20 concurrent)
    participant PS as PricingService.getPrice
    participant Client as PricingClient<br/>(RestTemplate 1s/2s timeouts)
    participant API as Pricing API
    participant Cache as PriceCache

    Caller->>PC: GET /api/prices/{cusip}
    PC->>R: getPrice(cusip) via Spring proxy

    alt Circuit OPEN
        R->>CB: attempt
        CB-->>R: CallNotPermittedException
        Note over R: ignored by Retry, so no retry
        R->>Cache: cachedPrice → lastKnown(cusip)
        Cache-->>R: Price (or null → PriceUnavailableException)
    else Circuit CLOSED / HALF_OPEN
        loop up to 3 attempts (backoff 200ms, 400ms)
            R->>CB: attempt
            CB->>BH: acquire permit
            alt Bulkhead full
                BH-->>CB: BulkheadFullException
                CB-->>R: failure (recorded by CB, not retried)
            else Permit acquired
                BH->>PS: invoke
                PS->>Client: get(cusip)
                Client->>API: GET /prices/{cusip}
                alt 200 OK
                    API-->>Client: Price JSON
                    Client-->>PS: Price
                    PS->>Cache: put(cusip, price)
                    PS-->>R: Price ✅ (CB records success)
                else Timeout / IO error or 5xx
                    API-->>Client: timeout / 5xx
                    Client-->>R: ResourceAccessException / HttpServerErrorException
                    Note over CB,R: CB records failure. Retry tries again if attempts remain
                else 4xx (e.g. unknown CUSIP)
                    API-->>Client: 4xx
                    Client-->>R: HttpClientErrorException
                    Note over CB,R: ignored by CB, not retried
                end
            end
        end

        opt Call still failing (retries used up or exception not retried)
            R->>R: cachedPrice(cusip, t)
            alt t is HttpClientErrorException
                R-->>PC: rethrow 4xx error (no stale data)
            else cached price exists
                R->>Cache: lastKnown(cusip)
                Cache-->>R: stale Price (logged as WARN)
            else nothing cached
                R-->>PC: PriceUnavailableException
            end
        end
    end

    alt Price returned
        R-->>PC: Price
        PC-->>Caller: 200 OK + Price
    else PriceUnavailableException
        PC-->>Caller: 503 Service Unavailable
    else HttpClientErrorException
        PC-->>Caller: 500 (no mapping to 4xx yet)
    end
```

## Notes

- **Aspect order is fixed** as Retry → CircuitBreaker → Bulkhead → method, whatever order the
  annotations are written in. That's why the fallback sits on `@Retry`: on `@CircuitBreaker` it would
  catch the first failure and Retry would never retry. Each retry attempt counts separately in the
  circuit breaker's sliding window.
- **A full bulkhead** counts as a circuit breaker failure. `BulkheadFullException` isn't in
  `retry-exceptions`, so the call goes straight to the fallback.
- **A 4xx from the pricing API reaches the caller as a 500.** Add an `@ExceptionHandler` for
  `HttpClientErrorException` to pass it through as a 4xx (for example 404 for an unknown CUSIP).
- **Settings** are under `resilience4j.*` and `app.pricing.*` in `application.yml`.
