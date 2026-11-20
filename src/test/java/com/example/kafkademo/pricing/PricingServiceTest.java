package com.example.kafkademo.pricing;

import com.example.kafkademo.model.Price;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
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
class PricingServiceTest {

    @SpringBootConfiguration
    @EnableAutoConfiguration(exclude = KafkaAutoConfiguration.class)
    @Import({PricingService.class, PriceCache.class})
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
    void retriesTransientFailureAndCachesResult() {
        Price fresh = price("RETRY0001", "101.25");
        when(pricingClient.get("RETRY0001"))
                .thenThrow(new ResourceAccessException("read timed out"))
                .thenReturn(fresh);

        assertThat(pricingService.getPrice("RETRY0001")).isEqualTo(fresh);
        verify(pricingClient, times(2)).get("RETRY0001");
        assertThat(priceCache.lastKnown("RETRY0001")).isEqualTo(fresh);
    }

    @Test
    void fallsBackToLastKnownPriceAfterRetriesExhausted() {
        Price earlier = price("STALE0001", "99.50");
        priceCache.put("STALE0001", earlier);
        when(pricingClient.get("STALE0001")).thenThrow(new HttpServerErrorException(HttpStatus.BAD_GATEWAY));

        assertThat(pricingService.getPrice("STALE0001")).isEqualTo(earlier);
        verify(pricingClient, times(3)).get("STALE0001");
    }

    @Test
    void throwsPriceUnavailableWhenNothingCached() {
        when(pricingClient.get("NOCACHE01")).thenThrow(new ResourceAccessException("connect refused"));

        assertThatThrownBy(() -> pricingService.getPrice("NOCACHE01"))
                .isInstanceOf(PriceUnavailableException.class)
                .hasCauseInstanceOf(ResourceAccessException.class);
    }

    @Test
    void clientErrorIsNotRetriedOrMaskedByCache() {
        priceCache.put("BADCUSIP1", price("BADCUSIP1", "1.00"));
        when(pricingClient.get("BADCUSIP1")).thenThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND));

        assertThatThrownBy(() -> pricingService.getPrice("BADCUSIP1"))
                .isInstanceOf(HttpClientErrorException.class);
        verify(pricingClient).get("BADCUSIP1");
        assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isZero();
    }

    @Test
    void openCircuitSkipsCallAndServesCache() {
        Price earlier = price("OPEN00001", "42.00");
        priceCache.put("OPEN00001", earlier);
        circuitBreaker.transitionToOpenState();

        assertThat(pricingService.getPrice("OPEN00001")).isEqualTo(earlier);
        verify(pricingClient, never()).get("OPEN00001");
    }
}
