package com.example.kafkademo.consumer;

import com.example.kafkademo.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    /** In-memory store of processed events, exposed via REST for demo/testing. */
    private final List<OrderEvent> received = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}", concurrency = "3")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        log.info("Consumed order {} from {}-{}@{}", event.orderId(), record.topic(), record.partition(), record.offset());
        if (event.quantity() > 1000) {
            // Simulated business failure -> retried, then routed to the DLT
            throw new IllegalArgumentException("Quantity too large: " + event.quantity());
        }
        received.add(event);
    }

    @KafkaListener(topics = "${app.kafka.topic}.DLT", groupId = "${spring.kafka.consumer.group-id}-dlt")
    public void consumeDlt(ConsumerRecord<String, OrderEvent> record) {
        log.warn("Dead-lettered order {}", record.key());
    }

    public List<OrderEvent> getReceived() {
        return List.copyOf(received);
    }
}
