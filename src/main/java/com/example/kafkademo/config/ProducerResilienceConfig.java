package com.example.kafkademo.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.apache.kafka.common.errors.RetriableException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

@Configuration
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class ProducerResilienceConfig {

    @Bean(destroyMethod = "shutdown")
    public ScheduledExecutorService producerRetryScheduler() {
        return Executors.newSingleThreadScheduledExecutor();
    }

    @Bean
    public Retry producerRetry(@Value("${app.resilience.producer.retry.max-attempts:3}") int maxAttempts,
                               @Value("${app.resilience.producer.retry.wait-duration:1s}") Duration waitDuration) {
        return Retry.of("orderProducer", RetryConfig.custom()
                .maxAttempts(maxAttempts)
                .waitDuration(waitDuration)
                .retryOnException(ProducerResilienceConfig::isRetriableKafkaFailure)
                .build());
    }

    @Bean
    public CircuitBreaker producerCircuitBreaker(
            @Value("${app.resilience.producer.circuit-breaker.sliding-window-size:10}") int windowSize,
            @Value("${app.resilience.producer.circuit-breaker.minimum-number-of-calls:5}") int minimumCalls,
            @Value("${app.resilience.producer.circuit-breaker.failure-rate-threshold:50}") float failureRate,
            @Value("${app.resilience.producer.circuit-breaker.wait-duration-in-open-state:30s}") Duration openDuration,
            @Value("${app.resilience.producer.circuit-breaker.slow-call-duration-threshold:5s}") Duration slowCallDuration,
            @Value("${app.resilience.producer.circuit-breaker.slow-call-rate-threshold:50}") float slowCallRate,
            @Value("${app.resilience.producer.circuit-breaker.permitted-number-of-calls-in-half-open-state:3}") int halfOpenCalls) {
        return CircuitBreaker.of("orderProducer", CircuitBreakerConfig.custom()
                .slidingWindowSize(windowSize)
                .minimumNumberOfCalls(minimumCalls)
                .failureRateThreshold(failureRate)
                .waitDurationInOpenState(openDuration)
                .recordException(ProducerResilienceConfig::isRetriableKafkaFailure)
                .slowCallDurationThreshold(slowCallDuration)
                .slowCallRateThreshold(slowCallRate)
                .permittedNumberOfCallsInHalfOpenState(halfOpenCalls)
                .ignoreException(failure -> !isRetriableKafkaFailure(failure))
                .build());
    }

    private static boolean isRetriableKafkaFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof RetriableException) {
                return true;
            }
        }
        return false;
    }
}
