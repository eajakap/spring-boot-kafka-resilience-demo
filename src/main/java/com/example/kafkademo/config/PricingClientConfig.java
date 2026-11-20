package com.example.kafkademo.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;

@Configuration
public class PricingClientConfig {

    /** Keep read-timeout below the circuit breaker's slow-call threshold so slow calls surface as failures. */
    @Bean
    public RestTemplate pricingRestTemplate(RestTemplateBuilder builder,
                                            @Value("${app.pricing.base-url}") String baseUrl,
                                            @Value("${app.pricing.connect-timeout:1s}") Duration connectTimeout,
                                            @Value("${app.pricing.read-timeout:2s}") Duration readTimeout) {
        return builder.rootUri(baseUrl)
                .setConnectTimeout(connectTimeout)
                .setReadTimeout(readTimeout)
                .build();
    }
}
