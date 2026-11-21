package com.example.kafkademo.config;

import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.RetryRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PricingRetryLoggingConfig {

    private static final Logger log = LoggerFactory.getLogger(PricingRetryLoggingConfig.class);

    @Bean
    public InitializingBean pricingRetryLogger(RetryRegistry retryRegistry) {
        return () -> retryRegistry.retry("pricing").getEventPublisher()
                .onRetry(event -> log.warn("Pricing retry attempt {} after {}",
                        event.getNumberOfRetryAttempts(), event.getLastThrowable().toString()));
    }

    @Bean
    public InitializingBean pricingCircuitBreakerLogger(CircuitBreakerRegistry registry) {
        return () -> registry.circuitBreaker("pricing").getEventPublisher()
                .onStateTransition(event ->
                        log.info("Pricing circuit breaker: {}", event.getStateTransition()))
                .onCallNotPermitted(event ->
                        log.warn("Pricing call rejected by circuit breaker"));
    }

    @Bean
    public InitializingBean pricingBulkheadLogger(BulkheadRegistry registry) {
        return () -> registry.bulkhead("pricing").getEventPublisher()
                .onCallRejected(event ->
                        log.warn("Pricing call rejected by bulkhead: concurrency limit reached"));
    }
}
