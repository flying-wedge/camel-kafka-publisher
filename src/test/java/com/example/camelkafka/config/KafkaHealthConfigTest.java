package com.example.camelkafka.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - KafkaHealthConfig")
class KafkaHealthConfigTest {

    @Test
    @DisplayName("Forwards only security-related producer properties to the admin client")
    void keepsOnlySecurityProperties() {
        Map<String, String> producerProperties = new LinkedHashMap<>();
        producerProperties.put("security.protocol", "SASL_SSL");
        producerProperties.put("sasl.mechanism", "PLAIN");
        producerProperties.put("sasl.jaas.config", "jaas-config");
        producerProperties.put("ssl.truststore.location", "/certs/truststore.jks");
        producerProperties.put("compression.type", "snappy");
        producerProperties.put("client.id", "camel-kafka-producer");
        producerProperties.put("bootstrap.servers", "ignored:9092");

        Map<String, String> security = KafkaHealthConfig.securityProperties(producerProperties);

        assertThat(security).containsOnlyKeys(
                "security.protocol", "sasl.mechanism", "sasl.jaas.config", "ssl.truststore.location");
    }

    @Test
    @DisplayName("Matches prefixes case-insensitively and handles keys without a suffix")
    void matchesPrefixesCaseInsensitively() {
        Map<String, String> producerProperties = Map.of(
                "SASL.MECHANISM", "SCRAM-SHA-512",
                "ssl", "enabled");

        Map<String, String> security = KafkaHealthConfig.securityProperties(producerProperties);

        assertThat(security).containsEntry("SASL.MECHANISM", "SCRAM-SHA-512")
                .containsEntry("ssl", "enabled");
    }

    @Test
    @DisplayName("Returns an empty map when no security properties are configured")
    void ignoresUnrelatedProperties() {
        assertThat(KafkaHealthConfig.securityProperties(Map.of("compression.type", "lz4"))).isEmpty();
    }
}
