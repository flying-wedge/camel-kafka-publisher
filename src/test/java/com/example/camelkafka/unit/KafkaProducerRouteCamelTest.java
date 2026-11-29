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

import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.MessageMetricsService;
import com.example.camelkafka.support.LocalKafkaBroker;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.model.OutputDefinition;
import org.apache.camel.model.ProcessorDefinition;
import org.apache.camel.model.RouteDefinition;
import org.apache.camel.model.ToDefinition;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@LocalKafkaBroker
@SpringBootTest(properties = {
        "app.kafka.default-topic=events.general",
        "app.publishing.max-redeliveries=0",
        "app.publishing.redelivery-delay-ms=0"
})
@CamelSpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@DisplayName("Unit Tests - Camel KafkaProducerRoute with Mock Endpoints")
class KafkaProducerRouteCamelTest {

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producerTemplate;

    @Autowired
    private MessageMetricsService metricsService;

    @BeforeEach
    void setUp() throws Exception {
        metricsService.resetMetrics();

        // The Spring context is shared across methods, so a static "advised"
        // flag would leak into a fresh context after a rerun. Inspect the
        // route model instead: a new context always lacks the mock endpoint.
        if (!isKafkaOutputAdvised()) {
            AdviceWith.adviceWith(camelContext, KafkaProducerRoute.ROUTE_ID_PUBLISH, a -> {
                a.weaveById(KafkaProducerRoute.ENDPOINT_ID_KAFKA_PRODUCER)
                        .replace().to("mock:kafka-output");
            });
        }
    }

    private boolean isKafkaOutputAdvised() {
        org.apache.camel.model.ModelCamelContext modelContext =
                (org.apache.camel.model.ModelCamelContext) camelContext;
        RouteDefinition route = modelContext.getRouteDefinition(KafkaProducerRoute.ROUTE_ID_PUBLISH);
        return route != null && containsMockOutput(route.getOutputs());
    }

    private boolean containsMockOutput(List<ProcessorDefinition<?>> outputs) {
        for (ProcessorDefinition<?> output : outputs) {
            if (output instanceof ToDefinition to && "mock:kafka-output".equals(to.getUri())) {
                return true;
            }
            if (output instanceof OutputDefinition<?> parent && containsMockOutput(parent.getOutputs())) {
                return true;
            }
        }
        return false;
    }

    @Test
    @DisplayName("Should route event through Camel, set headers, serialize to JSON, and record success")
    void testSuccessfulMessageRoute() throws Exception {
        MockEndpoint mockKafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        mockKafka.reset();
        mockKafka.expectedMessageCount(1);
        mockKafka.expectedHeaderReceived(KafkaProducerRoute.HEADER_EVENT_TYPE, "ORDER_CREATED");
        mockKafka.expectedHeaderReceived(KafkaConstants.KEY, "order-key-1");

        EventMessage eventMessage = new EventMessage(
                "ORDER_CREATED",
                "test-client",
                Map.of("orderId", 12345, "total", 99.99),
                Map.of("region", "US-WEST")
        );

        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, "events.general");
        headers.put(KafkaConstants.KEY, "order-key-1");
        headers.put(KafkaProducerRoute.HEADER_CORRELATION_ID, "corr-test-1");
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, "ORDER_CREATED");

        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, eventMessage, headers);

        mockKafka.assertIsSatisfied();

        // Verify body received by mock converted to String contains JSON fields
        String bodyString = mockKafka.getExchanges().get(0).getIn().getBody(String.class);
        assertNotNull(bodyString);
        assertTrue(bodyString.contains("ORDER_CREATED"));
        assertTrue(bodyString.contains("12345"));

        // Payload size must describe the serialized bytes Kafka receives.
        assertEquals(bodyString.getBytes(StandardCharsets.UTF_8).length,
                mockKafka.getExchanges().get(0).getIn()
                        .getHeader(KafkaProducerRoute.HEADER_PAYLOAD_SIZE, Integer.class));

        // Verify metrics
        assertEquals(1, metricsService.getDashboardMetrics().getTotalProcessed());
        assertEquals(1, metricsService.getDashboardMetrics().getTotalSucceeded());
        assertEquals(0, metricsService.getDashboardMetrics().getTotalFailed());
    }

    @Test
    @DisplayName("Should use default topic when topic header is missing")
    void testDefaultTopicFallback() throws Exception {
        MockEndpoint mockKafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        mockKafka.reset();
        mockKafka.expectedMessageCount(1);

        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, "PING");

        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, "Simple String Body", headers);

        mockKafka.assertIsSatisfied();
        assertEquals(1, metricsService.getDashboardMetrics().getTotalSucceeded());
        assertNotNull(mockKafka.getExchanges().get(0).getIn()
                .getHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, String.class));
    }

    @Test
    @DisplayName("Should use default topic and correlation id when headers are blank")
    void testBlankHeadersUseDefaults() throws Exception {
        MockEndpoint mockKafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        mockKafka.reset();
        mockKafka.expectedMessageCount(1);

        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, "   ");
        headers.put(KafkaProducerRoute.HEADER_CORRELATION_ID, "   ");
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, "BLANK_HEADERS");

        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, "body", headers);

        mockKafka.assertIsSatisfied();
        var exchange = mockKafka.getExchanges().get(0);
        assertEquals("events.general",
                exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class));
        assertNotNull(exchange.getIn().getHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, String.class));
        assertNotEquals("   ",
                exchange.getIn().getHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, String.class));
    }

    @Test
    @DisplayName("Should pass through pre-serialized byte payloads and measure their size")
    void testByteArrayPayloadAndSize() throws Exception {
        MockEndpoint mockKafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        mockKafka.reset();
        mockKafka.expectedMessageCount(1);

        byte[] payload = "{\"raw\":true}".getBytes(StandardCharsets.UTF_8);
        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, "events.raw");
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, "RAW_EVENT");

        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, payload, headers);

        mockKafka.assertIsSatisfied();
        var exchange = mockKafka.getExchanges().get(0);
        assertEquals(payload.length, exchange.getIn()
                .getHeader(KafkaProducerRoute.HEADER_PAYLOAD_SIZE, Integer.class));
        assertEquals(1, metricsService.getDashboardMetrics().getTotalSucceeded());
    }

    @Test
    @DisplayName("Should record a failure and route the exchange to the DLQ when Kafka throws")
    void testFailedMessageIsRecordedAndRoutedToDlq() throws Exception {
        MockEndpoint mockKafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        mockKafka.reset();
        mockKafka.whenAnyExchangeReceived(exchange -> {
            throw new IllegalStateException("simulated kafka outage");
        });

        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, "events.failures");
        headers.put(KafkaConstants.KEY, "failure-key");
        headers.put(KafkaProducerRoute.HEADER_CORRELATION_ID, "corr-failure-1");
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, "FAILURE_TEST");

        assertThrows(CamelExecutionException.class, () -> producerTemplate.sendBodyAndHeaders(
                KafkaProducerRoute.DIRECT_PUBLISH_URI, Map.of("id", 1), headers));

        assertEquals(1, metricsService.getDashboardMetrics().getTotalProcessed());
        assertEquals(0, metricsService.getDashboardMetrics().getTotalSucceeded());
        assertEquals(1, metricsService.getDashboardMetrics().getTotalFailed());
        assertEquals("FAILED", metricsService.getDashboardMetrics().getRecentMessages().get(0).getStatus());
        assertTrue(metricsService.getDashboardMetrics().getRecentMessages().get(0).getErrorMessage()
                .contains("simulated kafka outage"));
    }
}
