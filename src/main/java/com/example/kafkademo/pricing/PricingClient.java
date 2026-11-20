package com.example.kafkademo.pricing;

import com.example.kafkademo.model.Price;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/** Thin HTTP client for the pricing service; resilience is applied by {@link PricingService}. */
@Component
public class PricingClient {

    private final RestTemplate restTemplate;

    public PricingClient(RestTemplate pricingRestTemplate) {
        this.restTemplate = pricingRestTemplate;
    }

    public Price get(String cusip) {
        Price price = restTemplate.getForObject("/prices/{cusip}", Price.class, cusip);
        if (price == null) {
            throw new RestClientException("Empty price response for " + cusip);
        }
        return price;
    }
}
