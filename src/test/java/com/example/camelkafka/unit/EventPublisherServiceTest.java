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

package com.example.camelkafka.unit;

import com.example.camelkafka.config.IdempotencyProperties;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.model.PublishErrorCode;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.EventPublisherService;
import com.example.camelkafka.service.InMemoryIdempotencyStore;
import com.example.camelkafka.service.PublishBulkhead;
import com.example.camelkafka.service.PublishingGuard;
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

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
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
    private PublishingGuard guard;
    private InMemoryIdempotencyStore idempotencyStore;

    @BeforeEach
    void setUp() {
        MDC.clear();
        publishingProperties = new PublishingProperties();
        guard = new PublishingGuard(publishingProperties);
        idempotencyStore = new InMemoryIdempotencyStore(new IdempotencyProperties());
        publisherService = newService(publishingProperties);
    }

    private EventPublisherService newService(PublishingProperties properties) {
        return new EventPublisherService(producerTemplate, kafkaCamelConfig, properties,
                guard, new PublishBulkhead(properties), idempotencyStore);
    }

    @Test
    @DisplayName("Publishes to the default topic and enriches headers and metadata")
    @SuppressWarnings("unchecked")
    void publishesToDefaultTopicWithMetadata() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        PublishRequest request = new PublishRequest("ORDER_CREATED", null, null, Map.of("id", 7));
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
        assertThat(headers).containsEntry(KafkaConstants.OVERRIDE_TOPIC, "events.general");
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
        EventPublisherService restrictedService = new EventPublisherService(producerTemplate,
                kafkaCamelConfig, restricted, new PublishingGuard(restricted),
                new PublishBulkhead(restricted),
                new InMemoryIdempotencyStore(new IdempotencyProperties()));

        PublishResponse response = restrictedService.publishEvent(
                new PublishRequest("ORDER", "forbidden.topic", "k", "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.TOPIC_NOT_ALLOWED.getCode());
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
    @DisplayName("Returns a generic failure with a stable code and no internal cause")
    void returnsFailureForCamelException() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        doThrow(new CamelExecutionException("wrapped", null, new IllegalStateException("broker down")))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        PublishResponse response = publisherService.publishEvent(
                new PublishRequest("ORDER", null, "k", "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.DELIVERY_FAILED.getCode());
        assertThat(response.getMessage()).doesNotContain("broker down").contains("correlationId");
        assertThat(response.getCorrelationId()).isNotBlank();
    }

    @Test
    @DisplayName("Translates a generic failure without leaking its message")
    void returnsFailureForGenericException() {
        doThrow(new IllegalStateException("internal stack detail"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        PublishResponse response = publisherService.publishEvent(
                new PublishRequest("ORDER", "events.orders", null, "body"));

        assertThat(response.getStatus()).isEqualTo("FAILED");
        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.DELIVERY_FAILED.getCode());
        assertThat(response.getMessage()).doesNotContain("internal stack detail");
    }

    @Test
    @DisplayName("Suppresses a retry with the same idempotency key")
    void suppressesDuplicateIdempotencyKey() {
        PublishRequest request = new PublishRequest("ORDER", "events.orders", "k", "body");
        request.setIdempotencyKey("idem-123");

        PublishResponse first = publisherService.publishEvent(request);
        PublishResponse second = publisherService.publishEvent(request);

        assertThat(first.getStatus()).isEqualTo("SUCCESS");
        assertThat(second.getStatus()).isEqualTo("SUCCESS");
        assertThat(second.getDuplicate()).isTrue();
        verify(producerTemplate, org.mockito.Mockito.times(1))
                .sendBodyAndHeaders(anyString(), any(), anyMap());
    }

    @Test
    @DisplayName("Opens the circuit after consecutive failures and fails fast")
    void opensCircuitAfterConsecutiveFailures() {
        publishingProperties.setCircuitFailureThreshold(1);
        publishingProperties.setCircuitOpenMs(60_000L);
        doThrow(new IllegalStateException("outage"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        PublishResponse first = publisherService.publishEvent(
                new PublishRequest("ORDER", "events.orders", null, "body"));
        PublishResponse second = publisherService.publishEvent(
                new PublishRequest("ORDER", "events.orders", null, "body"));

        assertThat(first.getErrorCode()).isEqualTo(PublishErrorCode.DELIVERY_FAILED.getCode());
        assertThat(second.getErrorCode()).isEqualTo(PublishErrorCode.CIRCUIT_OPEN.getCode());
        assertThat(guard.isOpen()).isTrue();
        verify(producerTemplate, org.mockito.Mockito.times(1))
                .sendBodyAndHeaders(anyString(), any(), anyMap());
    }

    @Test
    @DisplayName("Fails fast when the bulkhead is saturated")
    void failsFastWhenBulkheadSaturated() {
        PublishingProperties single = new PublishingProperties();
        single.setMaxConcurrentPublishes(1);
        PublishBulkhead bulkhead = new PublishBulkhead(single);
        assertThat(bulkhead.tryAcquire()).isTrue();
        EventPublisherService service = new EventPublisherService(producerTemplate, kafkaCamelConfig,
                single, new PublishingGuard(single), bulkhead, idempotencyStore);

        PublishResponse response = service.publishEvent(
                new PublishRequest("ORDER", "events.orders", null, "body"));

        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.SERVER_BUSY.getCode());
        bulkhead.release();
    }

    @Test
    @DisplayName("Handles a null request without throwing")
    void handlesNullRequest() {
        PublishResponse response = publisherService.publishEvent(null);
        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.INVALID_REQUEST.getCode());
    }

    @Test
    @DisplayName("Rejects an idempotency key that is already in progress")
    void rejectsInProgressIdempotencyKey() {
        PublishRequest request = new PublishRequest("ORDER", "events.orders", null, "body");
        request.setIdempotencyKey("in-progress");
        assertThat(idempotencyStore.claim("in-progress"))
                .isEqualTo(com.example.camelkafka.service.IdempotencyStore.Claim.ACQUIRED);

        PublishResponse response = publisherService.publishEvent(request);

        assertThat(response.getErrorCode()).isEqualTo(PublishErrorCode.IDEMPOTENCY_IN_PROGRESS.getCode());
    }

    @Test
    @DisplayName("Generates a new correlation id when the MDC value is unsafe")
    void rejectsUnsafeMdcCorrelationId() {
        MDC.put("correlationId", "\"><script>");
        try {
            PublishResponse response = publisherService.publishEvent(
                    new PublishRequest("ORDER", "events.orders", null, "body"));
            assertThat(response.getCorrelationId()).doesNotContain("<").doesNotContain("\"");
        } finally {
            MDC.clear();
        }
    }

    @Test
    @DisplayName("Stops a batch once its wall-clock budget is exhausted")
    void capsBatchDuration() {
        long batchStart = System.currentTimeMillis();
        publishingProperties.setMaxBatchDurationMs(1L);
        org.mockito.Mockito.doAnswer(invocation -> {
            // Wait for the configured budget to expire without a tight sleep.
            await().atMost(Duration.ofSeconds(2)).pollInterval(Duration.ofMillis(5))
                    .until(() -> System.currentTimeMillis() - batchStart > 1L);
            return null;
        }).when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        List<PublishResponse> responses = publisherService.publishBatch(List.of(
                new PublishRequest("A", "events.a", null, "one"),
                new PublishRequest("B", "events.b", null, "two")));

        assertThat(responses).hasSize(2);
        assertThat(responses.get(1).getErrorCode()).isEqualTo(PublishErrorCode.BATCH_TIMEOUT.getCode());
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
    @DisplayName("A duplicate result during a half-open probe leaves the circuit usable")
    void duplicateDoesNotWedgeHalfOpenCircuit() {
        publishingProperties.setCircuitFailureThreshold(1);
        publishingProperties.setCircuitOpenMs(50L);
        doThrow(new IllegalStateException("outage"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        assertThat(publisherService.publishEvent(new PublishRequest("ORDER", "events.orders", null, "body"))
                .getErrorCode()).isEqualTo(PublishErrorCode.DELIVERY_FAILED.getCode());
        assertThat(guard.isOpen()).isTrue();

        idempotencyStore.claim("wedge-duplicate");
        idempotencyStore.complete("wedge-duplicate");
        await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isOpen());

        PublishRequest duplicate = new PublishRequest("ORDER", "events.orders", null, "body");
        duplicate.setIdempotencyKey("wedge-duplicate");
        assertThat(publisherService.publishEvent(duplicate).getDuplicate()).isTrue();

        await().atMost(Duration.ofSeconds(2)).until(guard::allowRequest);
    }

    @Test
    @DisplayName("An in-progress result during a half-open probe leaves the circuit usable")
    void inProgressDoesNotWedgeHalfOpenCircuit() {
        publishingProperties.setCircuitFailureThreshold(1);
        publishingProperties.setCircuitOpenMs(50L);
        doThrow(new IllegalStateException("outage"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        assertThat(publisherService.publishEvent(new PublishRequest("ORDER", "events.orders", null, "body"))
                .getErrorCode()).isEqualTo(PublishErrorCode.DELIVERY_FAILED.getCode());
        assertThat(guard.isOpen()).isTrue();

        idempotencyStore.claim("wedge-in-progress");
        await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isOpen());

        PublishRequest inProgress = new PublishRequest("ORDER", "events.orders", null, "body");
        inProgress.setIdempotencyKey("wedge-in-progress");
        assertThat(publisherService.publishEvent(inProgress).getErrorCode())
                .isEqualTo(PublishErrorCode.IDEMPOTENCY_IN_PROGRESS.getCode());

        await().atMost(Duration.ofSeconds(2)).until(guard::allowRequest);
    }

    @Test
    @DisplayName("Handles null and empty batches without calling Camel")
    void handlesNullAndEmptyBatches() {
        assertThat(publisherService.publishBatch(null)).isEmpty();
        assertThat(publisherService.publishBatch(List.of())).isEmpty();

        verify(producerTemplate, never()).sendBodyAndHeaders(anyString(), any(), anyMap());
    }
}
