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

import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.support.ConsumerRouteTestSupport;
import org.apache.camel.component.kafka.KafkaConstants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers the fallback, unknown-metadata and byte-array payload paths of the
 * log-only consumer route without connecting to a broker.
 */
@DisplayName("Unit Tests - consumer route fallback logging branches")
class ConsumerRouteFallbackCoverageTest extends ConsumerRouteTestSupport {

    @BeforeEach
    void setUpRoute() throws Exception {
        startConsumerRoute("fallback.topic", "consumer-coverage-group", "direct:consumer-coverage");
    }

    @AfterEach
    void tearDownRoute() throws Exception {
        stopConsumerRoute();
    }

    @Test
    @DisplayName("Uses the configured topic and unknown placeholders when metadata headers are missing")
    void fallsBackToConfiguredTopicAndLogsUnknownMetadata() {
        template.sendBody("direct:consumer-coverage", "plain-body");

        assertThat(appender.list).hasSize(1);
        assertThat(appender.list.get(0).getFormattedMessage())
                .contains("kafka_consumer_message")
                .contains("correlationId=unknown")
                .contains("topic=fallback.topic")
                .contains("partition=unknown")
                .contains("offset=unknown")
                .contains("plain-body");
    }

    @Test
    @DisplayName("Treats a blank topic header as missing and decodes a byte array payload")
    void treatsBlankTopicAsMissingAndDecodesBytePayload() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, "   ");
        headers.put(EventHeaders.CORRELATION_ID, "cid-bytes");
        headers.put(KafkaConstants.PARTITION, 3);
        headers.put(KafkaConstants.OFFSET, 7L);

        template.sendBodyAndHeaders("direct:consumer-coverage",
                "binary-payload".getBytes(StandardCharsets.UTF_8), headers);

        assertThat(appender.list).hasSize(1);
        assertThat(appender.list.get(0).getFormattedMessage())
                .contains("correlationId=cid-bytes")
                .contains("topic=fallback.topic")
                .contains("partition=3")
                .contains("offset=7")
                .contains("binary-payload");
    }

    @Test
    @DisplayName("Logs a null body as the literal null rather than failing")
    void logsNullBody() {
        template.sendBody("direct:consumer-coverage", (Object) null);

        assertThat(appender.list).hasSize(1);
        assertThat(appender.list.get(0).getFormattedMessage()).contains("payload=null");
    }
}
