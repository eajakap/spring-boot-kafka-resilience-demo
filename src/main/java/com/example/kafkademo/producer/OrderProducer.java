package com.example.kafkademo.producer;

import com.example.kafkademo.model.OrderEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;

@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final String topic;
    private final Retry retry;
    private final CircuitBreaker circuitBreaker;
    private final ScheduledExecutorService retryScheduler;

    public OrderProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate,
                         @Value("${app.kafka.topic}") String topic,
                         Retry producerRetry, CircuitBreaker producerCircuitBreaker,
                         ScheduledExecutorService producerRetryScheduler) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.retry = producerRetry;
        this.circuitBreaker = producerCircuitBreaker;
        this.retryScheduler = producerRetryScheduler;
    }

    /** Keyed by orderId so all events for an order land on the same partition (ordering). */
    public CompletableFuture<SendResult<String, OrderEvent>> send(OrderEvent event) {
        Supplier<CompletionStage<SendResult<String, OrderEvent>>> send = () -> {
            try {
                return kafkaTemplate.send(topic, event.orderId(), event);
            } catch (RuntimeException ex) {
                return CompletableFuture.failedFuture(ex);
            }
        };
        var protectedSend = CircuitBreaker.decorateCompletionStage(circuitBreaker, send);
        return Retry.decorateCompletionStage(retry, retryScheduler, protectedSend).get()
                .toCompletableFuture()
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish order {}", event.orderId(), ex);
                    } else {
                        var md = result.getRecordMetadata();
                        log.info("Published order {} -> {}-{}@{}", event.orderId(), md.topic(), md.partition(), md.offset());
                    }
                });
    }
}
