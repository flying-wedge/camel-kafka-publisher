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

import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.support.LocalKafkaBroker;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that a failing DLQ endpoint does not lose events: the exchange is
 * persisted to the local fallback store instead.
 */
@LocalKafkaBroker
@SpringBootTest(properties = {
        "app.kafka.default-topic=events.general",
        "app.kafka.dead-letter-endpoint=mock:dlq-fail",
        "app.publishing.max-redeliveries=0",
        "app.dlq.max-retries=0",
        "app.dlq.retry-delay-ms=0"
})
@CamelSpringBootTest
@DirtiesContext
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - DLQ fallback")
class DlqFallbackRouteCamelTest {

    /** One isolated directory per test class/JVM, created and cleaned by JUnit. */
    @TempDir
    static Path fallbackDirectory;

    @DynamicPropertySource
    static void dlqFallbackDirectory(DynamicPropertyRegistry registry) {
        registry.add("app.dlq.fallback-directory", () -> fallbackDirectory.toString());
    }

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producerTemplate;

    @BeforeEach
    void setUp() throws Exception {
        AdviceWith.adviceWith(camelContext, KafkaProducerRoute.ROUTE_ID_PUBLISH, advice ->
                advice.weaveById(KafkaProducerRoute.ENDPOINT_ID_KAFKA_PRODUCER)
                        .replace().to("mock:kafka-output"));

        MockEndpoint kafka = camelContext.getEndpoint("mock:kafka-output", MockEndpoint.class);
        kafka.reset();
        kafka.whenAnyExchangeReceived(exchange -> {
            throw new IllegalStateException("broker unavailable");
        });

        MockEndpoint dlq = camelContext.getEndpoint("mock:dlq-fail", MockEndpoint.class);
        dlq.reset();
        dlq.whenAnyExchangeReceived(exchange -> {
            throw new IllegalStateException("dlq endpoint unavailable");
        });
    }

    @Test
    @DisplayName("Persists the event locally when both Kafka and the DLQ endpoint are down")
    void persistsWhenDlqFails() throws Exception {
        Map<String, Object> headers = Map.of(
                KafkaConstants.TOPIC, "events.orders",
                KafkaProducerRoute.HEADER_CORRELATION_ID, "dlq-fallback-1",
                KafkaProducerRoute.HEADER_EVENT_TYPE, "ORDER");

        assertThrows(CamelExecutionException.class, () -> producerTemplate.sendBodyAndHeaders(
                KafkaProducerRoute.DIRECT_PUBLISH_URI, Map.of("id", 42), headers));

        assertTrue(Files.isDirectory(fallbackDirectory), "fallback directory must exist");
        try (Stream<Path> files = Files.list(fallbackDirectory)) {
            assertTrue(files.anyMatch(path -> path.getFileName().toString().endsWith(".jsonl")),
                    "a fallback file must be written");
        }
    }
}
