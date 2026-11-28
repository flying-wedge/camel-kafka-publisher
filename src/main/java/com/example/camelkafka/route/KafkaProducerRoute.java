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

package com.example.camelkafka.route;

import com.example.camelkafka.api.CorrelationIds;
import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.config.DeadLetterProperties;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.service.DeadLetterService;
import com.example.camelkafka.service.MessageMetricsService;
import com.example.camelkafka.service.PublishMetricsRecorder;
import com.example.camelkafka.service.TopicValidator;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Defines the event-publishing route, its metrics interceptors and the
 * dead-letter route.
 *
 * <p>The ingress route validates the topic against the allowlist, enriches
 * missing correlation identifiers, serializes non-string payloads to JSON and
 * publishes to a fixed Kafka endpoint using
 * {@link KafkaConstants#OVERRIDE_TOPIC}. The target topic is never interpolated
 * into an endpoint URI, so it cannot inject Kafka endpoint options or grow an
 * unbounded dynamic-endpoint cache. Failures are recorded once, routed to
 * {@code direct:kafka-dlq}, and rethrown to the caller.</p>
 */
@Component
public class KafkaProducerRoute extends RouteBuilder {

    /** Endpoint invoked by the publishing service to deliver an event. */
    public static final String DIRECT_PUBLISH_URI = "direct:publish-to-kafka";

    /** Endpoint that receives exchanges after a publication failure. */
    public static final String DIRECT_DLQ_URI = "direct:kafka-dlq";

    /** Route ID of the main publishing route. */
    public static final String ROUTE_ID_PUBLISH = "kafka-event-publisher-route";

    /** Route ID of the dead-letter route. */
    public static final String ROUTE_ID_DLQ = "kafka-dead-letter-queue-route";

    /** ID of the Kafka producer endpoint. */
    public static final String ENDPOINT_ID_KAFKA_PRODUCER = "kafka-producer-endpoint";

    /** Header carrying the correlation identifier. */
    public static final String HEADER_CORRELATION_ID = EventHeaders.CORRELATION_ID;

    /** Header carrying the business event type. */
    public static final String HEADER_EVENT_TYPE = EventHeaders.EVENT_TYPE;

    /** Header carrying the payload size in UTF-8 bytes. */
    public static final String HEADER_PAYLOAD_SIZE = EventHeaders.PAYLOAD_SIZE;

    /** Exchange property storing the publication start time. */
    public static final String PROPERTY_START_TIME = EventHeaders.PROPERTY_START_TIME;

    /** Header carrying the original topic on a failure. */
    public static final String HEADER_ORIGINAL_TOPIC = EventHeaders.ORIGINAL_TOPIC;

    /** Header carrying the failure reason on a DLQ exchange. */
    public static final String HEADER_FAILURE_REASON = EventHeaders.FAILURE_REASON;

    /** Header carrying the failure timestamp on a DLQ exchange. */
    public static final String HEADER_FAILURE_TIMESTAMP = EventHeaders.FAILURE_TIMESTAMP;

    private final KafkaCamelConfig kafkaCamelConfig;
    private final PublishingProperties publishingProperties;
    private final DeadLetterProperties deadLetterProperties;
    private final DeadLetterService deadLetterService;
    private final TopicValidator topicValidator;
    private final PublishMetricsRecorder metricsRecorder;

    /**
     * Creates the route definitions.
     *
     * @param kafkaCamelConfig configuration providing the default topic
     * @param metricsService metrics sink for delivery outcomes
     * @param publishingProperties externalized retry and allowlist settings
     * @param deadLetterProperties DLQ retry settings
     * @param deadLetterService durable DLQ fallback
     */
    public KafkaProducerRoute(KafkaCamelConfig kafkaCamelConfig, MessageMetricsService metricsService,
                              PublishingProperties publishingProperties,
                              DeadLetterProperties deadLetterProperties,
                              DeadLetterService deadLetterService) {
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.publishingProperties = publishingProperties;
        this.deadLetterProperties = deadLetterProperties;
        this.deadLetterService = deadLetterService;
        this.topicValidator = new TopicValidator(publishingProperties);
        this.metricsRecorder = new PublishMetricsRecorder(metricsService);
    }

    /**
     * Builds the ingress, failure-handling and dead-letter routes.
     */
    @Override
    public void configure() {

        // Global exception handler for publishing failures.
        onException(Exception.class)
                .maximumRedeliveries(publishingProperties.getMaxRedeliveries())
                .redeliveryDelay(publishingProperties.getRedeliveryDelayMs())
                .backOffMultiplier(publishingProperties.getRedeliveryBackoffMultiplier())
                .handled(false)
                .process(metricsRecorder::recordFailure)
                // Send a copy so the DLQ route's own error handling cannot clear
                // the original caller-visible exception. A replay failure is
                // logged by the metrics recorder but is never re-DLQed: the
                // original entry stays in the fallback file for a later retry.
                .process(exchange -> {
                    if (!Boolean.TRUE.equals(exchange.getIn().getHeader(EventHeaders.REPLAY_MARKER))) {
                        deadLetterService.sendToDlq(exchange);
                    }
                });

        // Dead-letter route: retry the configured endpoint, then persist to the
        // durable local fallback if it is still unavailable. handled(true) keeps
        // the original publish exception as the caller-visible failure.
        from(DIRECT_DLQ_URI)
                .routeId(ROUTE_ID_DLQ)
                .onException(Exception.class)
                    .maximumRedeliveries(deadLetterProperties.getMaxRetries())
                    .redeliveryDelay(deadLetterProperties.getRetryDelayMs())
                    .handled(true)
                    .process(exchange -> deadLetterService.storeFallback(exchange,
                            exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class)))
                    .log(LoggingLevel.ERROR,
                            "dlq_delivery_failed correlationId=${header.X-Correlation-ID} reason=${exception.message}")
                .end()
                .log(LoggingLevel.DEBUG, "Routing failed message [${header.X-Correlation-ID}] to DLQ storage")
                .to(kafkaCamelConfig.getDeadLetterEndpoint());

        // Main ingress route.
        from(DIRECT_PUBLISH_URI)
                .routeId(ROUTE_ID_PUBLISH)
                .process(exchange -> exchange.setProperty(PROPERTY_START_TIME, System.currentTimeMillis()))
                .process(exchange -> {
                    String correlationId = CorrelationIds.resolve(
                            exchange.getIn().getHeader(HEADER_CORRELATION_ID, String.class));
                    exchange.getIn().setHeader(HEADER_CORRELATION_ID, correlationId);

                    String topic = topicValidator.resolve(
                            exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class),
                            kafkaCamelConfig::getDefaultTopic);
                    topicValidator.requireValid(topic);
                    exchange.getIn().setHeader(KafkaConstants.TOPIC, topic);
                    exchange.getIn().setHeader(KafkaConstants.OVERRIDE_TOPIC, topic);
                })
                .log(LoggingLevel.DEBUG,
                        "Publishing event [Type: ${header.X-Event-Type}, CID: ${header.X-Correlation-ID}] to Kafka topic: ${header.kafka.TOPIC}")
                .choice()
                    .when(exchange -> !(exchange.getIn().getBody() instanceof String
                            || exchange.getIn().getBody() instanceof byte[]))
                        .marshal().json()
                .end()
                .process(exchange -> {
                    Object body = exchange.getIn().getBody();
                    byte[] serialized;
                    if (body instanceof byte[] bytes) {
                        serialized = bytes;
                    } else if (body instanceof String text) {
                        serialized = text.getBytes(StandardCharsets.UTF_8);
                    } else {
                        serialized = exchange.getIn().getBody(byte[].class);
                    }
                    exchange.getIn().setHeader(HEADER_PAYLOAD_SIZE,
                            Objects.requireNonNullElse(serialized, new byte[0]).length);
                })
                // Fixed endpoint; the validated topic travels through the
                // OVERRIDE_TOPIC header and is never part of the endpoint URI.
                .to("kafka:{{app.kafka.default-topic}}?brokers={{camel.component.kafka.brokers}}")
                .id(ENDPOINT_ID_KAFKA_PRODUCER)
                .process(metricsRecorder::recordSuccess)
                .log(LoggingLevel.DEBUG, "Successfully published event [CID: ${header.X-Correlation-ID}]");
    }
}
