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

import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.config.KafkaConsumerProperties;
import com.example.camelkafka.security.SensitiveDataSanitizer;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Optional log-only consumer for a separate Kafka topic.
 *
 * <p>The route performs no processing, publishing, metrics recording or
 * dead-letter handling: every consumed exchange is logged at INFO with its
 * correlation identifier (when present), topic, partition/offset (when
 * available) and payload. It is registered only when
 * {@code app.kafka.consumer.enabled=true}, so it cannot disrupt existing
 * tests or deployments.</p>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka.consumer", name = "enabled", havingValue = "true")
public class KafkaConsumerRoute extends RouteBuilder {

    /** Route ID of the log-only consumer route. */
    public static final String ROUTE_ID_CONSUMER = "kafka-event-consumer-route";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaConsumerRoute.class);

    private final KafkaConsumerProperties properties;

    /**
     * Creates the consumer route.
     *
     * @param properties bound consumer settings
     */
    public KafkaConsumerRoute(KafkaConsumerProperties properties) {
        this.properties = properties;
    }

    /**
     * Defines a Kafka consumer that only logs each received message.
     */
    @Override
    public void configure() {
        // Endpoint options use Spring property placeholders, so the configured
        // topic is never interpolated into a URI by string concatenation.
        from("kafka:{{app.kafka.consumer.topic}}"
                        + "?brokers={{camel.component.kafka.brokers}}"
                        + "&groupId={{app.kafka.consumer.group-id}}"
                        + "&autoOffsetReset={{app.kafka.consumer.auto-offset-reset}}")
                .routeId(ROUTE_ID_CONSUMER)
                .process(exchange -> {
                    String correlationId = exchange.getIn().getHeader(EventHeaders.CORRELATION_ID, String.class);
                    String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
                    if (topic == null || topic.isBlank()) {
                        topic = properties.getTopic();
                    }
                    Object partition = exchange.getIn().getHeader(KafkaConstants.PARTITION);
                    Object offset = exchange.getIn().getHeader(KafkaConstants.OFFSET);
                    LOG.info("kafka_consumer_message correlationId={} topic={} partition={} offset={} payload={}",
                            correlationId == null ? "unknown" : correlationId,
                            topic,
                            partition == null ? "unknown" : partition,
                            offset == null ? "unknown" : offset,
                            preview(exchange.getIn().getBody()));
                });
    }

    private static String preview(Object body) {
        String text = body instanceof byte[] bytes
                ? new String(bytes, StandardCharsets.UTF_8) : String.valueOf(body);
        String safe = SensitiveDataSanitizer.sanitize(text);
        return safe.length() > 512 ? safe.substring(0, 512) + "... [truncated]" : safe;
    }
}
