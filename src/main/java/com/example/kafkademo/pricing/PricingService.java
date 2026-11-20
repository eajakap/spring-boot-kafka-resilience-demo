package com.example.kafkademo.pricing;

import com.example.kafkademo.model.Price;
import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;

/**
 * Resilience4j nests these as Retry(CircuitBreaker(Bulkhead(call))) regardless of annotation order,
 * so the fallback lives on the outermost {@code @Retry}: retries run first, then the cache is used.
 * Must be invoked through the Spring proxy (i.e. from another bean) for the annotations to apply.
 */
@Service
public class PricingService {

    private static final Logger log = LoggerFactory.getLogger(PricingService.class);

    private final PricingClient pricingClient;
    private final PriceCache priceCache;

    public PricingService(PricingClient pricingClient, PriceCache priceCache) {
        this.pricingClient = pricingClient;
        this.priceCache = priceCache;
    }

    @Retry(name = "pricing", fallbackMethod = "cachedPrice")
    @CircuitBreaker(name = "pricing")
    @Bulkhead(name = "pricing")
    public Price getPrice(String cusip) {
        Price price = pricingClient.get(cusip);
        priceCache.put(cusip, price);
        return price;
    }

    private Price cachedPrice(String cusip, Throwable t) {
        if (t instanceof HttpClientErrorException clientError) {
            // 4xx means the request is wrong (e.g. unknown CUSIP), not that pricing is down - don't mask it with stale data
            throw clientError;
        }
        Price last = priceCache.lastKnown(cusip);
        if (last == null) {
            throw new PriceUnavailableException(cusip, t);
        }
        log.warn("Pricing unavailable for {} ({}), serving last known price as of {}", cusip, t.toString(), last.asOf());
        return last;
    }
}
