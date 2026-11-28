package com.example.camelkafka.integration;

import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.EventPublisherService;
import com.example.camelkafka.service.MessageMetricsService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"events.integration", "events.general"})
@TestPropertySource(properties = {
        "camel.component.kafka.brokers=${spring.embedded.kafka.brokers}",
        "app.kafka.default-topic=events.general"
})
@DirtiesContext
class KafkaPublishingIntegrationTest {

    @Autowired
    private EventPublisherService publisherService;

    @Autowired
    private MessageMetricsService metricsService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void testPublishEventRoutesToKafkaAndUpdatesMetrics() {
        String testTopic = "events.integration";
        String eventType = "TEST_INTEGRATION_EVENT";
        String partitionKey = "PK-100";
        Map<String, Object> payload = Map.of("key", "test-val", "number", 42);

        PublishRequest request = new PublishRequest(eventType, testTopic, partitionKey, payload);
        PublishResponse response = publisherService.publishEvent(request);

        assertNotNull(response);
        assertEquals("SUCCESS", response.getStatus());
        assertEquals(testTopic, response.getTopic());
        assertNotNull(response.getCorrelationId());
        assertTrue(response.getDurationMs() >= 0);

        // Verify message was delivered to Kafka topic
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-group-" + System.currentTimeMillis(), "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                consumerProps, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(Collections.singletonList(testTopic));

            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
            assertFalse(records.isEmpty(), "Should have received messages from topic");

            ConsumerRecord<String, String> singleRecord = records.iterator().next();
            assertEquals(partitionKey, singleRecord.key());
            assertTrue(singleRecord.value().contains("TEST_INTEGRATION_EVENT"));
            assertTrue(singleRecord.value().contains("test-val"));
        }

        // Verify metrics
        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertTrue(metrics.getTotalSucceeded() >= 1);
        assertEquals(100.0, metrics.getSuccessRatePercent());
        assertTrue(metrics.getEventsByType().containsKey(eventType));
        assertTrue(metrics.getEventsByTopic().containsKey(testTopic));
    }
}
