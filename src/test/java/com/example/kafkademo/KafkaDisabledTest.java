package com.example.kafkademo;

import com.example.kafkademo.consumer.OrderConsumer;
import com.example.kafkademo.model.Price;
import com.example.kafkademo.pricing.PricingClient;
import com.example.kafkademo.producer.OrderProducer;
import java.math.BigDecimal;
import java.time.Instant;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class KafkaDisabledTest {

    @Autowired MockMvc mvc;
    @Autowired ApplicationContext context;
    @MockBean PricingClient pricingClient;

    @Test
    void defaultConfigurationDisablesKafkaOrderOperations() throws Exception {
        assertThat(context.getBeansOfType(OrderProducer.class)).isEmpty();
        assertThat(context.getBeansOfType(OrderConsumer.class)).isEmpty();
        assertThat(context.getBeansOfType(NewTopic.class)).isEmpty();

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId":"cust-1","product":"Laptop","quantity":2,"price":10}
                                """))
                .andExpect(status().isServiceUnavailable());
        mvc.perform(get("/api/orders/consumed"))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void pricingRemainsAvailable() throws Exception {
        when(pricingClient.get("TEST123")).thenReturn(
                new Price("TEST123", BigDecimal.TEN, Instant.parse("2026-01-01T00:00:00Z")));

        mvc.perform(get("/api/prices/TEST123"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cusip").value("TEST123"))
                .andExpect(jsonPath("$.price").value(10));
    }
}
