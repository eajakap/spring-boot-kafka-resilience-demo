package com.example.kafkademo;

import com.example.kafkademo.model.OrderEvent;
import com.example.kafkademo.producer.OrderProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@ActiveProfiles("docker")
@EmbeddedKafka(partitions = 3, topics = {"orders", "orders.DLT"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrderFlowTest {

    @Autowired
    OrderProducer producer;

    @Test
    void publishesOrder() throws Exception {
        var event = new OrderEvent("o-1", "acct-9", "product", 1, BigDecimal.TEN, Instant.now());

        var result = producer.send(event).get(10, TimeUnit.SECONDS);

        assertThat(result.getRecordMetadata().topic()).isEqualTo("orders");
        assertThat(result.getProducerRecord().key()).isEqualTo("o-1");
        assertThat(result.getProducerRecord().value()).isEqualTo(event);
    }
}
