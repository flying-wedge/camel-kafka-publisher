/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.example.camelkafka.integration;

import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.EventPublisherService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Verifies the real Kafka producer path against a Testcontainers broker.
 *
 * <p>Docker is required by default, so CI cannot silently skip the real-broker
 * test. Developers without Docker can opt out explicitly with
 * {@code -DskipDockerTests=true}.</p>
 */
@SpringBootTest
@Testcontainers
@DisabledIfSystemProperty(named = "skipDockerTests", matches = "true")
@TestPropertySource(properties = {
        "app.kafka.default-topic=events.testcontainers",
        "app.publishing.max-redeliveries=0",
        "app.publishing.allowed-topic-pattern=^[A-Za-z0-9._-]{1,249}$"
})
@Timeout(value = 240, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - Testcontainers Kafka")
class KafkaTestcontainersIntegrationTest {

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private EventPublisherService publisherService;

    @Test
    @DisplayName("Publishes and consumes an event through a real broker")
    void publishesAndConsumesThroughTestcontainers() {
        String topic = "events.testcontainers";
        String marker = "TESTCONTAINERS_VERIFY";

        PublishResponse response = publisherService.publishEvent(
                new PublishRequest(marker, topic, "tc-key", Map.of("source", "testcontainers")));

        assertThat(response.getStatus()).isEqualTo("SUCCESS");
        assertThat(response.getTopic()).isEqualTo(topic);

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "testcontainers-group-" + System.nanoTime());
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            consumer.subscribe(List.of(topic));
            AtomicReference<ConsumerRecord<String, String>> received = new AtomicReference<>();
            await().alias("consuming the testcontainers event from topic " + topic)
                    .atMost(Duration.ofSeconds(30))
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                        for (ConsumerRecord<String, String> record : records) {
                            if (record.value() != null && record.value().contains(marker)) {
                                received.set(record);
                                break;
                            }
                        }
                        assertThat(received.get())
                                .as("event with marker %s in topic %s", marker, topic)
                                .isNotNull();
                    });

            assertThat(received.get().value()).contains(marker).contains("testcontainers");
            assertThat(received.get().key()).isEqualTo("tc-key");
        }
    }
}
