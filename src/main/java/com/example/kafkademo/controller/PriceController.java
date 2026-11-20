package com.example.kafkademo.controller;

import com.example.kafkademo.model.Price;
import com.example.kafkademo.pricing.PricingService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/prices")
public class PriceController {

    private final PricingService pricingService;

    public PriceController(PricingService pricingService) {
        this.pricingService = pricingService;
    }

    @GetMapping("/{cusip}")
    public Price price(@PathVariable String cusip) {
        return pricingService.getPrice(cusip);
    }
}
