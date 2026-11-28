package com.example.kafkademo.controller;

import com.example.kafkademo.consumer.OrderConsumer;
import com.example.kafkademo.model.OrderEvent;
import com.example.kafkademo.producer.OrderProducer;
import jakarta.validation.Valid;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final ObjectProvider<OrderProducer> producer;
    private final ObjectProvider<OrderConsumer> consumer;

    public OrderController(ObjectProvider<OrderProducer> producer, ObjectProvider<OrderConsumer> consumer) {
        this.producer = producer;
        this.consumer = consumer;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> publish(@Valid @RequestBody OrderEvent request) throws Exception {
        OrderEvent event = new OrderEvent(
                request.orderId() != null ? request.orderId() : UUID.randomUUID().toString(),
                request.customerId(), request.product(), request.quantity(), request.price(), Instant.now());

        OrderProducer availableProducer = producer.getIfAvailable();
        if (availableProducer == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka is disabled");
        }
        var md = availableProducer.send(event).get().getRecordMetadata();
        return ResponseEntity.accepted().body(Map.of(
                "orderId", event.orderId(),
                "topic", md.topic(),
                "partition", md.partition(),
                "offset", md.offset()));
    }

    @GetMapping("/consumed")
    public List<OrderEvent> consumed() {
        OrderConsumer availableConsumer = consumer.getIfAvailable();
        if (availableConsumer == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka is disabled");
        }
        return availableConsumer.getReceived();
    }
}
