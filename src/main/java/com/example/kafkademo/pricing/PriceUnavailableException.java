package com.example.kafkademo.pricing;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

/** Pricing call failed and there is no last known price to fall back to. */
@ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
public class PriceUnavailableException extends RuntimeException {

    public PriceUnavailableException(String cusip, Throwable cause) {
        super("No price available for " + cusip, cause);
    }
}
