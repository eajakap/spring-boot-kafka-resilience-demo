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

    /**
     * Returns the price for the given CUSIP, or the last known price if the pricing service is unavailable.
     * These Resilience4j annotations protect calls to the external pricing service. They all use the pricing configuration in application.yml.
     * • @Retry retries transient failures, such as timeouts or HTTP 5xx responses, up to three total attempts.
     *          If the operation ultimately fails, it calls cachedPrice, which returns a cached price when available.
     *          It does not mask HTTP 4xx errors.
     * • @CircuitBreaker tracks failed and slow calls. When its threshold is reached, it opens and temporarily rejects
     *      calls to the pricing service. After 30 seconds, it allows limited calls to check for recovery.
     * • @Bulkhead limits concurrent pricing calls to 20. Additional calls are rejected immediately rather than queued.
     * The effective nesting is Retry → Circuit Breaker → Bulkhead → pricing call, so each retry attempt passes through the breaker and bulkhead.
     * These protections apply when getPrice is called through the Spring-managed proxy, as it is from PriceController.
     * @param cusip the CUSIP of the security
     * @return the price of the security
     */
    @Retry(name = "pricing", fallbackMethod = "cachedPrice")
    @CircuitBreaker(name = "pricing")
    @Bulkhead(name = "pricing")
    public Price getPrice(String cusip) {
        Price price = pricingClient.get(cusip);
        priceCache.put(cusip, price);
        return price;
    }

    /**
     * Returns the last known price for the given CUSIP if the pricing service is unavailable.
     * @param cusip the CUSIP of the security
     * @param t the exception that caused the fallback
     * @return the last known price of the security
     */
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
