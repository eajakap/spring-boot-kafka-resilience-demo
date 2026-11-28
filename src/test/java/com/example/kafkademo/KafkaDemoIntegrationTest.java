package com.example.kafkademo;

import com.example.kafkademo.consumer.OrderConsumer;
import com.example.kafkademo.model.OrderEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end test: spins up a real Kafka broker in Docker (Testcontainers),
 * publishes through the REST API and verifies the @KafkaListener consumed it.
 */
@Testcontainers
@ActiveProfiles("docker")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class KafkaDemoIntegrationTest {

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    TestRestTemplate rest;

    @Autowired
    OrderConsumer consumer;

    @Test
    void publishedOrderIsConsumed() {
        var request = new OrderEvent("order-123", "cust-1", "Laptop", 2, new BigDecimal("1299.99"), null);

        var response = rest.postForEntity("/api/orders", request, Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).containsEntry("orderId", "order-123").containsEntry("topic", "orders");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(consumer.getReceived())
                        .anySatisfy(e -> {
                            assertThat(e.orderId()).isEqualTo("order-123");
                            assertThat(e.product()).isEqualTo("Laptop");
                            assertThat(e.createdAt()).isNotNull();
                        }));
    }

    @Test
    void invalidRequestIsRejected() {
        var bad = new OrderEvent(null, "", "Laptop", 0, BigDecimal.ONE, null);

        var response = rest.postForEntity("/api/orders", bad, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
