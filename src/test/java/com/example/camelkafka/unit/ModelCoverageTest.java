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

import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.model.MessageMetric;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.observability.ComponentStatus;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - DTO accessors and value semantics")
class ModelCoverageTest {

    private static final Logger LOG = LoggerFactory.getLogger(ModelCoverageTest.class);

    @Test
    @DisplayName("EventMessage generates identifiers and defaults the source")
    void eventMessageDefaultsAndAccessors() {
        EventMessage event = new EventMessage();
        assertThat(event.getEventId()).isNotBlank();
        assertThat(event.getTimestamp()).isNotBlank();

        event.setEventId("e-1");
        event.setCorrelationId("c-1");
        event.setEventType("ORDER_CREATED");
        event.setSource("unit-test");
        event.setTimestamp("2026-01-01T00:00:00Z");
        event.setPayload(Map.of("id", 7));
        event.setMetadata(Map.of("region", "eu"));

        assertThat(event.getEventId()).isEqualTo("e-1");
        assertThat(event.getCorrelationId()).isEqualTo("c-1");
        assertThat(event.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.getSource()).isEqualTo("unit-test");
        assertThat(event.getTimestamp()).isEqualTo("2026-01-01T00:00:00Z");
        assertThat(event.getPayload()).isEqualTo(Map.of("id", 7));
        assertThat(event.getMetadata()).containsEntry("region", "eu");
        assertThat(event.toString()).contains("e-1").contains("ORDER_CREATED");

        EventMessage defaulted = new EventMessage("PAYMENT", null, "body", null);
        assertThat(defaulted.getSource()).isEqualTo("camel-kafka-middleware");
    }

    @Test
    @DisplayName("MessageMetric exposes constructor and setter state")
    void messageMetricAccessors() {
        MessageMetric metric = new MessageMetric();
        assertThat(metric.getTimestamp()).isNotBlank();

        MessageMetric populated = new MessageMetric("c-1", "ORDER", "events.orders", "k-1",
                "SUCCESS", 12L, null, 42);
        assertThat(populated.getCorrelationId()).isEqualTo("c-1");
        assertThat(populated.getEventType()).isEqualTo("ORDER");
        assertThat(populated.getTopic()).isEqualTo("events.orders");
        assertThat(populated.getPartitionKey()).isEqualTo("k-1");
        assertThat(populated.getStatus()).isEqualTo("SUCCESS");
        assertThat(populated.getDurationMs()).isEqualTo(12L);
        assertThat(populated.getPayloadSize()).isEqualTo(42);

        populated.setCorrelationId("c-2");
        populated.setEventType("PAYMENT");
        populated.setTopic("events.payments");
        populated.setPartitionKey("k-2");
        populated.setStatus("FAILED");
        populated.setDurationMs(99L);
        populated.setTimestamp("2026-01-01T00:00:00Z");
        populated.setErrorMessage("boom");
        populated.setPayloadSize(7);

        assertThat(populated.getCorrelationId()).isEqualTo("c-2");
        assertThat(populated.getEventType()).isEqualTo("PAYMENT");
        assertThat(populated.getTopic()).isEqualTo("events.payments");
        assertThat(populated.getPartitionKey()).isEqualTo("k-2");
        assertThat(populated.getStatus()).isEqualTo("FAILED");
        assertThat(populated.getDurationMs()).isEqualTo(99L);
        assertThat(populated.getTimestamp()).isEqualTo("2026-01-01T00:00:00Z");
        assertThat(populated.getErrorMessage()).isEqualTo("boom");
        assertThat(populated.getPayloadSize()).isEqualTo(7);

        populated.setErrorMessage(null);
        assertThat(populated.getErrorMessage()).isNull();
        populated.setErrorMessage("password: hunter2\nAuthorization: Bearer secret-token");
        assertThat(populated.getErrorMessage()).doesNotContain("hunter2")
                .doesNotContain("secret-token")
                .doesNotContain("\n");
    }

    @Test
    @DisplayName("PublishRequest exposes all publishing attributes")
    void publishRequestAccessors() {
        PublishRequest request = new PublishRequest("ORDER", "events.orders", "k-1", "payload");
        assertThat(request.getEventType()).isEqualTo("ORDER");
        assertThat(request.getTopic()).isEqualTo("events.orders");
        assertThat(request.getKey()).isEqualTo("k-1");
        assertThat(request.getPayload()).isEqualTo("payload");

        request.setEventType("PAYMENT");
        request.setTopic("events.payments");
        request.setKey("k-2");
        request.setPayload(Map.of("amount", 10));
        request.setSource("unit-test");
        request.setMetadata(Map.of("version", "2"));
        request.setIdempotencyKey("idem-1");

        assertThat(request.getEventType()).isEqualTo("PAYMENT");
        assertThat(request.getTopic()).isEqualTo("events.payments");
        assertThat(request.getKey()).isEqualTo("k-2");
        assertThat(request.getPayload()).isEqualTo(Map.of("amount", 10));
        assertThat(request.getSource()).isEqualTo("unit-test");
        assertThat(request.getMetadata()).containsEntry("version", "2");
        assertThat(request.getIdempotencyKey()).isEqualTo("idem-1");
    }

    @Test
    @DisplayName("PublishResponse factories produce the public API contract")
    void publishResponseFactoriesAndAccessors() {
        PublishResponse success = PublishResponse.success("c-1", "events.orders", "ORDER", 15L);
        assertThat(success.getStatus()).isEqualTo("SUCCESS");
        assertThat(success.getMessage()).contains("successfully");
        assertThat(success.getCorrelationId()).isEqualTo("c-1");
        assertThat(success.getTopic()).isEqualTo("events.orders");
        assertThat(success.getEventType()).isEqualTo("ORDER");
        assertThat(success.getDurationMs()).isEqualTo(15L);
        assertThat(success.getTimestamp()).isPositive();

        PublishResponse failure = PublishResponse.failure("c-2", "events.orders", "ORDER", "nope", 20L);
        assertThat(failure.getStatus()).isEqualTo("FAILED");
        assertThat(failure.getMessage()).isEqualTo("nope");

        PublishResponse empty = new PublishResponse();
        empty.setCorrelationId("c-3");
        empty.setStatus("FAILED");
        empty.setMessage("message");
        empty.setTopic("topic");
        empty.setEventType("TYPE");
        empty.setTimestamp(123L);
        empty.setDurationMs(456L);
        assertThat(empty.getCorrelationId()).isEqualTo("c-3");
        assertThat(empty.getStatus()).isEqualTo("FAILED");
        assertThat(empty.getMessage()).isEqualTo("message");
        assertThat(empty.getTopic()).isEqualTo("topic");
        assertThat(empty.getEventType()).isEqualTo("TYPE");
        assertThat(empty.getTimestamp()).isEqualTo(123L);
        assertThat(empty.getDurationMs()).isEqualTo(456L);
    }

    @Test
    @DisplayName("ComponentStatus exposes name, state and detail")
    void componentStatusAccessors() {
        ComponentStatus status = new ComponentStatus("camel", "UP", "routes=2");
        assertThat(status.getName()).isEqualTo("camel");
        assertThat(status.getStatus()).isEqualTo("UP");
        assertThat(status.getDetail()).isEqualTo("routes=2");

        ComponentStatus empty = new ComponentStatus();
        empty.setName("kafka");
        empty.setStatus("DOWN");
        empty.setDetail("no brokers");
        assertThat(empty.getName()).isEqualTo("kafka");
        assertThat(empty.getStatus()).isEqualTo("DOWN");
        assertThat(empty.getDetail()).isEqualTo("no brokers");
    }

    @Test
    @DisplayName("DashboardMetrics accessors are covered end to end")
    void dashboardMetricsAccessors() throws Exception {
        DashboardMetrics metrics = new DashboardMetrics();
        coverBeanAccessors(metrics);

        assertThat(metrics.getTotalProcessed()).isEqualTo(1L);
        assertThat(metrics.getTotalSucceeded()).isEqualTo(1L);
        assertThat(metrics.getTotalFailed()).isEqualTo(1L);
        assertThat(metrics.getSuccessRatePercent()).isEqualTo(1.0);
        assertThat(metrics.getFailureRatePercent()).isEqualTo(1.0);
        assertThat(metrics.getAverageLatencyMs()).isEqualTo(1.0);
        assertThat(metrics.getMinLatencyMs()).isEqualTo(1L);
        assertThat(metrics.getMaxLatencyMs()).isEqualTo(1L);
        assertThat(metrics.getP95LatencyMs()).isEqualTo(1.0);
        assertThat(metrics.getThroughputPerSecond()).isEqualTo(1.0);
        assertThat(metrics.getUptimeSeconds()).isEqualTo(1L);
        assertThat(metrics.getEventsByType()).isEmpty();
        assertThat(metrics.getEventsByTopic()).isEmpty();
        assertThat(metrics.getEventsByStatus()).isEmpty();
        assertThat(metrics.getRecentMessages()).isEmpty();
    }

    @Test
    @DisplayName("ObservabilitySnapshot accessors are covered end to end")
    void observabilitySnapshotAccessors() throws Exception {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        coverBeanAccessors(snapshot);

        assertThat(snapshot.getApplication()).isEqualTo("value");
        assertThat(snapshot.getVersion()).isEqualTo("value");
        assertThat(snapshot.getEnvironment()).isEqualTo("value");
        assertThat(snapshot.getJavaVersion()).isEqualTo("value");
        assertThat(snapshot.getOs()).isEqualTo("value");
        assertThat(snapshot.getHost()).isEqualTo("value");
        assertThat(snapshot.getTimestamp()).isEqualTo("value");
        assertThat(snapshot.getUptimeSeconds()).isEqualTo(1L);
        assertThat(snapshot.getAvailableProcessors()).isEqualTo(1);
        assertThat(snapshot.getSystemLoadAverage()).isEqualTo(1.0);
        assertThat(snapshot.getHeapUsedBytes()).isEqualTo(1L);
        assertThat(snapshot.getHeapCommittedBytes()).isEqualTo(1L);
        assertThat(snapshot.getHeapMaxBytes()).isEqualTo(1L);
        assertThat(snapshot.getNonHeapUsedBytes()).isEqualTo(1L);
        assertThat(snapshot.getLiveThreads()).isEqualTo(1L);
        assertThat(snapshot.getPeakThreads()).isEqualTo(1L);
        assertThat(snapshot.getGarbageCollections()).isEqualTo(1L);
        assertThat(snapshot.getGarbageCollectionTimeMs()).isEqualTo(1L);
        assertThat(snapshot.getHttpRequestsTotal()).isEqualTo(1L);
        assertThat(snapshot.getHttpErrorsTotal()).isEqualTo(1L);
        assertThat(snapshot.getHttpAverageLatencyMs()).isEqualTo(1.0);
        assertThat(snapshot.getHttpRequestsByStatus()).isEmpty();
        assertThat(snapshot.getMessagesProcessed()).isEqualTo(1L);
        assertThat(snapshot.getMessagesSucceeded()).isEqualTo(1L);
        assertThat(snapshot.getMessagesFailed()).isEqualTo(1L);
        assertThat(snapshot.getMessageSuccessRatePercent()).isEqualTo(1.0);
        assertThat(snapshot.getCamelStatus()).isEqualTo("value");
        assertThat(snapshot.getCamelRoutes()).isEqualTo(1);
        assertThat(snapshot.getKafkaBrokers()).isEqualTo("value");
        assertThat(snapshot.getDefaultTopic()).isEqualTo("value");
        assertThat(snapshot.getComponents()).isEmpty();
    }

    private void coverBeanAccessors(Object bean) throws Exception {
        for (Method setter : bean.getClass().getDeclaredMethods()) {
            if (Modifier.isPublic(setter.getModifiers())
                    && setter.getName().startsWith("set")
                    && setter.getParameterCount() == 1) {
                setter.invoke(bean, sampleValue(setter.getParameterTypes()[0]));
            }
        }
        for (Method getter : bean.getClass().getDeclaredMethods()) {
            if (Modifier.isPublic(getter.getModifiers())
                    && getter.getName().startsWith("get")
                    && getter.getParameterCount() == 0) {
                getter.invoke(bean);
            }
        }
    }

    private Object sampleValue(Class<?> type) {
        if (type == String.class) {
            return "value";
        }
        if (type == long.class || type == Long.class) {
            return 1L;
        }
        if (type == int.class || type == Integer.class) {
            return 1;
        }
        if (type == double.class || type == Double.class) {
            return 1.0;
        }
        if (type == float.class || type == Float.class) {
            return 1.0f;
        }
        if (type == short.class || type == Short.class) {
            return (short) 1;
        }
        if (type == byte.class || type == Byte.class) {
            return (byte) 1;
        }
        if (type == char.class || type == Character.class) {
            return 'v';
        }
        if (type == boolean.class || type == Boolean.class) {
            return true;
        }
        if (Map.class.isAssignableFrom(type)) {
            return Map.of();
        }
        if (List.class.isAssignableFrom(type)) {
            return List.of();
        }
        // Unknown setter types must not break the accessor sweep when a new
        // model attribute is introduced. null is accepted by any reference
        // type and is logged so the gap stays visible.
        LOG.debug("No sample value configured for setter type {}", type.getName());
        return null;
    }
}
