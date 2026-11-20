package com.example.kafkademo.controller;

import com.example.kafkademo.consumer.OrderConsumer;
import com.example.kafkademo.model.OrderEvent;
import com.example.kafkademo.producer.OrderProducer;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducer producer;
    private final OrderConsumer consumer;

    public OrderController(OrderProducer producer, OrderConsumer consumer) {
        this.producer = producer;
        this.consumer = consumer;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> publish(@Valid @RequestBody OrderEvent request) throws Exception {
        OrderEvent event = new OrderEvent(
                request.orderId() != null ? request.orderId() : UUID.randomUUID().toString(),
                request.customerId(), request.product(), request.quantity(), request.price(), Instant.now());

        var md = producer.send(event).get().getRecordMetadata();
        return ResponseEntity.accepted().body(Map.of(
                "orderId", event.orderId(),
                "topic", md.topic(),
                "partition", md.partition(),
                "offset", md.offset()));
    }

    @GetMapping("/consumed")
    public List<OrderEvent> consumed() {
        return consumer.getReceived();
    }
}
