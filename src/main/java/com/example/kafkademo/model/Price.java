package com.example.kafkademo.model;

import java.math.BigDecimal;
import java.time.Instant;

/** Price quote returned by the downstream pricing service. */
public record Price(String cusip, BigDecimal price, Instant asOf) {
}
