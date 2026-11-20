package com.example.kafkademo.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.Instant;

/** Event payload published to and consumed from Kafka (serialized as JSON). */
public record OrderEvent(
        String orderId,
        @NotBlank String customerId,
        @NotBlank String product,
        @Positive int quantity,
        @Positive BigDecimal price,
        Instant createdAt) {
}
