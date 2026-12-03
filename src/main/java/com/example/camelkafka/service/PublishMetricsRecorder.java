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

package com.example.camelkafka.service;

import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.security.SensitiveDataSanitizer;
import org.apache.camel.Exchange;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;

/**
 * Single implementation of exchange-header extraction and delivery telemetry
 * for the publishing route.
 *
 * <p>Success and failure paths use the same extraction logic, so latency,
 * topic, key, payload size and correlation identifiers cannot drift between
 * the two metric branches.</p>
 */
public final class PublishMetricsRecorder {

    private static final Logger LOG = LoggerFactory.getLogger(PublishMetricsRecorder.class);

    private final MessageMetricsService metricsService;

    /**
     * Creates a recorder.
     *
     * @param metricsService metrics sink for delivery outcomes
     */
    public PublishMetricsRecorder(MessageMetricsService metricsService) {
        this.metricsService = metricsService;
    }

    /**
     * Records a successful delivery and logs it.
     *
     * @param exchange completed publishing exchange
     */
    public void recordSuccess(Exchange exchange) {
        String correlationId = header(exchange, EventHeaders.CORRELATION_ID);
        String eventType = header(exchange, EventHeaders.EVENT_TYPE);
        String topic = header(exchange, KafkaConstants.TOPIC);
        String key = header(exchange, KafkaConstants.KEY);
        int payloadSize = payloadSize(exchange);
        long duration = duration(exchange);

        try {
            metricsService.recordSuccess(correlationId, eventType, topic, key, duration, payloadSize);
        } catch (RuntimeException ex) {
            // Telemetry must never turn an acknowledged Kafka delivery into a
            // failure that releases the claim or DLQs the already-sent event.
            LOG.warn("publish_success_metrics_failed correlationId={} reason={}",
                    correlationId, ex.getMessage());
        }
        LOG.debug("kafka_publish_succeeded eventType={} topic={} correlationId={} durationMs={}",
                eventType, topic, correlationId, duration);
    }

    /**
     * Records a failed delivery, annotates the exchange for the DLQ and logs it.
     *
     * @param exchange failed publishing exchange
     */
    public void recordFailure(Exchange exchange) {
        String correlationId = header(exchange, EventHeaders.CORRELATION_ID);
        String eventType = header(exchange, EventHeaders.EVENT_TYPE);
        String topic = header(exchange, KafkaConstants.TOPIC);
        String key = header(exchange, KafkaConstants.KEY);
        int payloadSize = payloadSize(exchange);
        long duration = duration(exchange);

        Exception cause = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
        String detail = Optional.ofNullable(cause).map(Throwable::getMessage)
                .orElse("Unknown Kafka publication error");
        // Only a sanitized reason may reach the metrics model, the DLQ headers
        // or any admin response. The unsanitized detail stays in this log line.
        String errorMsg = SensitiveDataSanitizer.sanitize(detail);

        try {
            metricsService.recordFailure(correlationId, eventType, topic, key, duration, errorMsg, payloadSize);
        } catch (RuntimeException ex) {
            LOG.warn("publish_failure_metrics_failed correlationId={} reason={}",
                    correlationId, ex.getMessage());
        }
        exchange.getIn().setHeader(EventHeaders.ORIGINAL_TOPIC, topic);
        exchange.getIn().setHeader(EventHeaders.FAILURE_REASON, errorMsg);
        exchange.getIn().setHeader(EventHeaders.FAILURE_TIMESTAMP, System.currentTimeMillis());
        LOG.error("kafka_publish_failed eventType={} topic={} correlationId={} durationMs={} reason={}",
                eventType, topic, correlationId, duration, detail);
    }

    private static String header(Exchange exchange, String name) {
        return exchange.getIn().getHeader(name, String.class);
    }

    private static int payloadSize(Exchange exchange) {
        return Objects.requireNonNullElse(
                exchange.getIn().getHeader(EventHeaders.PAYLOAD_SIZE, Integer.class), 0);
    }

    private static long duration(Exchange exchange) {
        long startTime = Objects.requireNonNullElse(
                exchange.getProperty(EventHeaders.PROPERTY_START_TIME, Long.class), System.currentTimeMillis());
        return System.currentTimeMillis() - startTime;
    }
}
