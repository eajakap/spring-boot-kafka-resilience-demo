package com.example.kafkademo.pricing;

import com.example.kafkademo.model.Price;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Last successfully fetched price per CUSIP, served as a stale fallback when pricing is unavailable. */
@Component
public class PriceCache {

    private final Map<String, Price> lastKnown = new ConcurrentHashMap<>();

    public void put(String cusip, Price price) {
        lastKnown.put(cusip, price);
    }

    /** @return the last known price, or {@code null} if this CUSIP has never been priced successfully */
    public Price lastKnown(String cusip) {
        return lastKnown.get(cusip);
    }
}
