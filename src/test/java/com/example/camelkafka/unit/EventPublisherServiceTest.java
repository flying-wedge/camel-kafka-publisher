package com.example.camelkafka.unit;

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.EventPublisherService;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - EventPublisherService")
class EventPublisherServiceTest {

    @Mock
    private ProducerTemplate producerTemplate;

    @Mock
    private KafkaCamelConfig kafkaCamelConfig;

    private EventPublisherService publisherService;
    private PublishingProperties publishingProperties;

    @BeforeEach
    void setUp() {
        MDC.clear();
        publishingProperties = new PublishingProperties();
        publisherService = new EventPublisherService(producerTemplate, kafkaCamelConfig, publishingProperties);
    }

    @Test
    @DisplayName("Publishes to the default topic and enriches headers and metadata")
    @SuppressWarnings("unchecked")
    void publishesToDefaultTopicWithMetadata() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        PublishRequest request = new PublishRequest("ORDER_CREATED", "  ", null, Map.of("id", 7));
        request.setSource(null);
        request.setMetadata(Map.of("region", "eu"));

        PublishResponse response = publisherService.publishEvent(request);

        assertThat(response.getStatus()).isEqualTo("SUCCESS");
        assertThat(response.getTopic()).isEqualTo("events.general");
        assertThat(response.getCorrelationId()).isNotBlank();
        assertThat(response.getDurationMs()).isGreaterThanOrEqualTo(0L);
        assertThat(MDC.get("correlationId")).isNull();

        ArgumentCaptor<Map<String, Object>> headersCaptor = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        verify(producerTemplate).sendBodyAndHeaders(
                eq(KafkaProducerRoute.DIRECT_PUBLISH_URI), bodyCaptor.capture(), headersCaptor.capture());

        Map<String, Object> headers = headersCaptor.getValue();
        assertThat(headers).containsEntry(KafkaConstants.TOPIC, "events.general");
        assertThat(headers).containsEntry(KafkaProducerRoute.HEADER_EVENT_TYPE, "ORDER_CREATED");
        assertThat(headers).containsEntry("X-Meta-region", "eu");
        assertThat(headers).doesNotContainKey(KafkaConstants.KEY);

        EventMessage message = (EventMessage) bodyCaptor.getValue();
        assertThat(message.getSource()).isEqualTo("camel-producer-service");
        assertThat(message.getCorrelationId()).isEqualTo(response.getCorrelationId());
    }

    @Test
    @DisplayName("Publishes to an explicit topic with key, source and no metadata")
    @SuppressWarnings("unchecked")
    void publishesToExplicitTopicWithKey() {
        PublishRequest request = new PublishRequest("PAYMENT", "events.payments", "pay-1", "body");
        request.setSource("checkout");

        PublishResponse response = publisherService.publishEvent(request);

        assertThat(response.getStatus()).isEqualTo("SUCCESS");
        assertThat(response.getTopic()).isEqualTo("events.payments");

        ArgumentCaptor<Map<String, Object>> headersCaptor = ArgumentCaptor.forClass(Map.class);
        verify(producerTemplate).sendBodyAndHeaders(
                eq(KafkaProducerRoute.DIRECT_PUBLISH_URI), any(EventMessage.class), headersCaptor.capture());
        assertThat(headersCaptor.getValue())
                .containsEntry(KafkaConstants.TOPIC, "events.payments")
                .containsEntry(KafkaConstants.KEY, "pay-1");
        verify(kafkaCamelConfig, never()).getDefaultTopic();
    }

    @Test
    @DisplayName("Rejects a topic that is outside the configured allowlist")
    void rejectsDisallowedTopic() {
        PublishingProperties restricted = new PublishingProperties();
        restricted.setAllowedTopicPattern("events\\.orders");
        EventPublisherService restrictedService =
                new EventPublisherService(producerTemplate, kafkaCamelConfig, restricted);

        PublishResponse response = restrictedService.publishEvent(
                new PublishRequest("ORDER", "forbidden.topic", "k", "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getMessage()).contains("allowlist");
        verify(producerTemplate, never()).sendBodyAndHeaders(anyString(), any(), anyMap());
    }

    @Test
    @DisplayName("Reuses and restores an incoming correlation id from the MDC")
    void reusesAndRestoresIncomingCorrelationId() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        MDC.put("correlationId", "request-cid-1");
        MDC.put("eventType", "previous-type");
        MDC.put("topic", "previous-topic");

        try {
            PublishResponse response = publisherService.publishEvent(
                    new PublishRequest("ORDER", null, null, "body"));

            assertThat(response.getCorrelationId()).isEqualTo("request-cid-1");
            assertThat(MDC.get("correlationId")).isEqualTo("request-cid-1");
            assertThat(MDC.get("eventType")).isEqualTo("previous-type");
            assertThat(MDC.get("topic")).isEqualTo("previous-topic");
        } finally {
            MDC.clear();
        }
    }

    @Test
    @DisplayName("Translates a Camel execution failure into a failed response")
    void returnsFailureForCamelException() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        doThrow(new CamelExecutionException("wrapped", null, new IllegalStateException("broker down")))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        PublishResponse response = publisherService.publishEvent(
                new PublishRequest("ORDER", null, "k", "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getMessage()).isEqualTo("broker down");
        assertThat(response.getCorrelationId()).isNotBlank();
    }

    @Test
    @DisplayName("Translates a generic failure without a cause into a failed response")
    void returnsFailureForGenericException() {
        doThrow(new IllegalStateException("generic failure"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        PublishResponse response = publisherService.publishEvent(
                new PublishRequest("ORDER", "events.orders", null, "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getMessage()).isEqualTo("generic failure");
    }

    @Test
    @DisplayName("Publishes all requests in a batch")
    void publishesBatch() {
        List<PublishResponse> responses = publisherService.publishBatch(List.of(
                new PublishRequest("A", "events.a", "k1", "one"),
                new PublishRequest("B", "events.b", "k2", "two")));

        assertThat(responses).hasSize(2);
        assertThat(responses).extracting(PublishResponse::getStatus).containsOnly("SUCCESS");
        verify(producerTemplate, org.mockito.Mockito.times(2))
                .sendBodyAndHeaders(anyString(), any(), anyMap());
    }

    @Test
    @DisplayName("Handles null and empty batches without calling Camel")
    void handlesNullAndEmptyBatches() {
        assertThat(publisherService.publishBatch(null)).isEmpty();
        assertThat(publisherService.publishBatch(List.of())).isEmpty();

        verify(producerTemplate, never()).sendBodyAndHeaders(anyString(), any(), anyMap());
    }
}
