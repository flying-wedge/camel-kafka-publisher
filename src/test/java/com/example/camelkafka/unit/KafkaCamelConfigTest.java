package com.example.camelkafka.unit;

import com.example.camelkafka.config.KafkaCamelConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - Kafka configuration holder")
class KafkaCamelConfigTest {

    @Test
    @DisplayName("Returns the injected broker list and default topic")
    void exposesConfigurationValues() {
        KafkaCamelConfig config = new KafkaCamelConfig();
        ReflectionTestUtils.setField(config, "kafkaBrokers", "broker-a:9092,broker-b:9092");
        ReflectionTestUtils.setField(config, "defaultTopic", "events.test");
        ReflectionTestUtils.setField(config, "deadLetterEndpoint", "kafka:events.dlq");

        assertThat(config.getKafkaBrokers()).isEqualTo("broker-a:9092,broker-b:9092");
        assertThat(config.getDefaultTopic()).isEqualTo("events.test");
        assertThat(config.getDeadLetterEndpoint()).isEqualTo("kafka:events.dlq");
    }
}
