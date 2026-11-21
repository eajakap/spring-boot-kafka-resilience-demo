package com.example.kafkademo.pricing;

import com.example.kafkademo.config.PricingRetryLoggingConfig;
import com.example.kafkademo.model.Price;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Exercises the real Resilience4j aspects (Retry -> CircuitBreaker -> Bulkhead) through the Spring proxy. */
@SpringBootTest(classes = PricingServiceTest.TestApp.class,
        properties = "resilience4j.retry.instances.pricing.wait-duration=1ms")
@ExtendWith(OutputCaptureExtension.class)
class PricingServiceTest {

    @SpringBootConfiguration
    @EnableAutoConfiguration(exclude = KafkaAutoConfiguration.class)
    @Import({PricingService.class, PriceCache.class, PricingRetryLoggingConfig.class})
    static class TestApp {
    }

    @MockBean
    private PricingClient pricingClient;

    @Autowired
    private PricingService pricingService;

    @Autowired
    private PriceCache priceCache;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    @Autowired
    private BulkheadRegistry bulkheadRegistry;

    private CircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp() {
        circuitBreaker = circuitBreakerRegistry.circuitBreaker("pricing");
        circuitBreaker.reset();
    }

    private static Price price(String cusip, String value) {
        return new Price(cusip, new BigDecimal(value), Instant.now());
    }

    @Test
    void retriesTransientFailureAndCachesResult(CapturedOutput output) {
        Price fresh = price("RETRY0001", "101.25");
        when(pricingClient.get("RETRY0001"))
                .thenThrow(new ResourceAccessException("read timed out"))
                .thenReturn(fresh);

        assertThat(pricingService.getPrice("RETRY0001")).isEqualTo(fresh);
        verify(pricingClient, times(2)).get("RETRY0001");
        assertThat(priceCache.lastKnown("RETRY0001")).isEqualTo(fresh);
        assertThat(output).contains("Pricing retry attempt 1 after",
                "ResourceAccessException: read timed out");
    }

    @Test
    void fallsBackToLastKnownPriceAfterRetriesExhausted(CapturedOutput output) {
        Price earlier = price("STALE0001", "99.50");
        priceCache.put("STALE0001", earlier);
        when(pricingClient.get("STALE0001")).thenThrow(new HttpServerErrorException(HttpStatus.BAD_GATEWAY));

        assertThat(pricingService.getPrice("STALE0001")).isEqualTo(earlier);
        verify(pricingClient, times(3)).get("STALE0001");
        assertThat(output).contains("Pricing retry attempt 1 after", "Pricing retry attempt 2 after");
    }

    @Test
    void throwsPriceUnavailableWhenNothingCached() {
        when(pricingClient.get("NOCACHE01")).thenThrow(new ResourceAccessException("connect refused"));

        assertThatThrownBy(() -> pricingService.getPrice("NOCACHE01"))
                .isInstanceOf(PriceUnavailableException.class)
                .hasCauseInstanceOf(ResourceAccessException.class);
    }

    @Test
    void clientErrorIsNotRetriedOrMaskedByCache(CapturedOutput output) {
        priceCache.put("BADCUSIP1", price("BADCUSIP1", "1.00"));
        when(pricingClient.get("BADCUSIP1")).thenThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND));

        assertThatThrownBy(() -> pricingService.getPrice("BADCUSIP1"))
                .isInstanceOf(HttpClientErrorException.class);
        verify(pricingClient).get("BADCUSIP1");
        assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isZero();
        assertThat(output).doesNotContain("Pricing retry attempt");
    }

    @Test
    void openCircuitSkipsCallAndServesCache(CapturedOutput output) {
        Price earlier = price("OPEN00001", "42.00");
        priceCache.put("OPEN00001", earlier);
        circuitBreaker.transitionToOpenState();

        assertThat(pricingService.getPrice("OPEN00001")).isEqualTo(earlier);
        verify(pricingClient, never()).get("OPEN00001");
        assertThat(output).contains("Pricing circuit breaker: State transition from CLOSED to OPEN",
                "Pricing call rejected by circuit breaker");
    }

    @Test
    void logsHalfOpenAndClosedTransitions(CapturedOutput output) {
        circuitBreaker.transitionToOpenState();
        circuitBreaker.transitionToHalfOpenState();
        circuitBreaker.transitionToClosedState();

        assertThat(output).contains("Pricing circuit breaker: State transition from OPEN to HALF_OPEN",
                "Pricing circuit breaker: State transition from HALF_OPEN to CLOSED");
    }

    @Test
    void logsBulkheadRejectionWhenAllPermitsAreInUse(CapturedOutput output) {
        Bulkhead bulkhead = bulkheadRegistry.bulkhead("pricing");
        int acquired = 0;
        try {
            for (int i = 0; i < bulkhead.getBulkheadConfig().getMaxConcurrentCalls(); i++) {
                assertThat(bulkhead.tryAcquirePermission()).isTrue();
                acquired++;
            }

            assertThatThrownBy(() -> pricingService.getPrice("BULKHEAD1"))
                    .isInstanceOf(PriceUnavailableException.class)
                    .hasCauseInstanceOf(BulkheadFullException.class);
            verify(pricingClient, never()).get("BULKHEAD1");
            assertThat(output).contains("Pricing call rejected by bulkhead: concurrency limit reached");
        } finally {
            for (int i = 0; i < acquired; i++) {
                bulkhead.releasePermission();
            }
        }
    }
}
