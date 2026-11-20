package com.example.kafkademo.producer;

import com.example.kafkademo.config.ProducerResilienceConfig;
import com.example.kafkademo.model.OrderEvent;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaProducerException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderProducerTest {

    private final ProducerResilienceConfig config = new ProducerResilienceConfig();
    private final OrderEvent event = new OrderEvent("order-1", "customer", "product", 1, BigDecimal.ONE, null);
    private KafkaTemplate<String, OrderEvent> template;
    private ScheduledExecutorService scheduler;
    private CircuitBreaker circuitBreaker;
    private OrderProducer producer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        template = mock(KafkaTemplate.class);
        scheduler = config.producerRetryScheduler();
        Retry retry = config.producerRetry(3, Duration.ofMillis(1));
        circuitBreaker = config.producerCircuitBreaker(2, 2, 50, Duration.ofSeconds(30),
                Duration.ofSeconds(5), 50, 3);
        producer = new OrderProducer(template, "orders", retry, circuitBreaker, scheduler);
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdownNow();
    }

    @Test
    void retriesAsynchronousKafkaFailuresAndReturnsSuccess() throws Exception {
        @SuppressWarnings("unchecked")
        SendResult<String, OrderEvent> result = mock(SendResult.class);
        var metadata = new RecordMetadata(new TopicPartition("orders", 0), 0, 0, 0, 0, 0);
        when(result.getRecordMetadata()).thenReturn(metadata);
        when(template.send("orders", event.orderId(), event))
                .thenReturn(CompletableFuture.failedFuture(new KafkaProducerException(null, "send failed", new TimeoutException())))
                .thenReturn(CompletableFuture.completedFuture(result));

        assertThat(producer.send(event).get(5, TimeUnit.SECONDS)).isSameAs(result);
        verify(template, times(2)).send("orders", event.orderId(), event);
        assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
    }

    @Test
    void doesNotRetryNonTransientFailure() {
        when(template.send("orders", event.orderId(), event))
                .thenReturn(CompletableFuture.failedFuture(new SerializationException("bad value")));

        assertThatThrownBy(() -> producer.send(event).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(SerializationException.class);
        verify(template).send("orders", event.orderId(), event);
        assertThat(circuitBreaker.getMetrics().getNumberOfBufferedCalls()).isZero();
    }

    @Test
    void opensCircuitOnTransientFailuresAndRejectsSubsequentCalls() {
        when(template.send("orders", event.orderId(), event))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException()));

        assertThatThrownBy(() -> producer.send(event).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(CallNotPermittedException.class);
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThatThrownBy(() -> producer.send(event).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(CallNotPermittedException.class);
        verify(template, times(2)).send(eq("orders"), eq(event.orderId()), any(OrderEvent.class));
    }

    @Test
    void retriesSynchronousKafkaFailures() throws Exception {
        @SuppressWarnings("unchecked")
        SendResult<String, OrderEvent> result = mock(SendResult.class);
        when(result.getRecordMetadata())
                .thenReturn(new RecordMetadata(new TopicPartition("orders", 0), 0, 0, 0, 0, 0));
        when(template.send("orders", event.orderId(), event))
                .thenThrow(new TimeoutException())
                .thenReturn(CompletableFuture.completedFuture(result));

        assertThat(producer.send(event).get(5, TimeUnit.SECONDS)).isSameAs(result);
        verify(template, times(2)).send("orders", event.orderId(), event);
    }

    @Test
    void reportsFailureAfterConfiguredAttempts() {
        circuitBreaker = config.producerCircuitBreaker(10, 5, 50, Duration.ofSeconds(30),
                Duration.ofSeconds(5), 50, 3);
        producer = new OrderProducer(template, "orders",
                config.producerRetry(3, Duration.ofMillis(1)), circuitBreaker, scheduler);
        when(template.send("orders", event.orderId(), event))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException()));

        assertThatThrownBy(() -> producer.send(event).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TimeoutException.class);
        verify(template, times(3)).send("orders", event.orderId(), event);
    }

    @Test
    void permitsTestSendAfterCircuitMovesToHalfOpen() throws Exception {
        circuitBreaker.transitionToOpenState();
        circuitBreaker.transitionToHalfOpenState();
        @SuppressWarnings("unchecked")
        SendResult<String, OrderEvent> result = mock(SendResult.class);
        when(result.getRecordMetadata())
                .thenReturn(new RecordMetadata(new TopicPartition("orders", 0), 0, 0, 0, 0, 0));
        when(template.send("orders", event.orderId(), event))
                .thenReturn(CompletableFuture.completedFuture(result));

        assertThat(producer.send(event).get(5, TimeUnit.SECONDS)).isSameAs(result);
        verify(template).send("orders", event.orderId(), event);
    }
}
