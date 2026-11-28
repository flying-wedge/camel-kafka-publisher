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

import com.example.camelkafka.config.DeadLetterProperties;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.DeadLetterService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * Regression coverage for durable dead-letter fallback under malformed input,
 * concurrent access, retention pressure and sensitive payloads.
 */
@DisplayName("Unit Tests - DeadLetterService durability regressions")
class DeadLetterServiceRegressionTest {

    @TempDir
    private Path tempDir;

    private DeadLetterProperties properties;
    private ProducerTemplate producerTemplate;
    private DeadLetterService service;

    @BeforeEach
    void setUp() {
        properties = new DeadLetterProperties();
        properties.setFallbackDirectory(tempDir.toString());
        producerTemplate = mock(ProducerTemplate.class);
        service = new DeadLetterService(properties, producerTemplate, new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("Malformed lines do not break listing or replay of valid entries")
    void malformedLinesDoNotBreakListOrReplay() throws Exception {
        assertThat(service.storeFallback(exchange("valid-1", "events.a", "ORDER", "{}"), null)).isTrue();
        Path file = firstFallbackFile();

        Files.writeString(file, "corrupted-line" + System.lineSeparator()
                        + "not-a-number\tbad\tevents.a\tORDER\treason\te30=" + System.lineSeparator(),
                StandardCharsets.UTF_8, StandardOpenOption.APPEND);

        assertThat(service.list(10)).hasSize(1);
        assertThat(service.replay(10)).isEqualTo(1);
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Concurrent fallback appends and replays do not lose entries")
    void concurrentAppendAndReplayDoNotLoseEntries() throws Exception {
        AtomicInteger replayed = new AtomicInteger();
        doAnswer(invocation -> {
            replayed.incrementAndGet();
            return null;
        }).when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> appender = executor.submit(() -> {
                for (int index = 0; index < 20; index++) {
                    service.storeFallback(exchange("cid-" + index, "events.a", "ORDER", "{}"), null);
                }
            });
            Future<?> replayer = executor.submit(() -> {
                while (!appender.isDone()) {
                    service.replay(5);
                }
            });

            appender.get(30, TimeUnit.SECONDS);
            replayer.get(30, TimeUnit.SECONDS);
            service.replay(100);

            assertThat(replayed.get()).as("every appended entry must be replayed exactly once")
                    .isEqualTo(20);
            assertThat(service.list(100)).isEmpty();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("Fallback files older than the retention window are pruned")
    void prunesOlderDays() throws Exception {
        String oldDay = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC)
                .format(Instant.now().minus(30, ChronoUnit.DAYS));
        Files.writeString(tempDir.resolve("dlq-" + oldDay + "-00.jsonl"), "old-entry\n");

        assertThat(service.storeFallback(exchange("today-1", "events.a", "ORDER", "{}"), null)).isTrue();

        try (Stream<Path> files = Files.list(tempDir)) {
            assertThat(files.map(path -> path.getFileName().toString()))
                    .noneMatch(name -> name.startsWith("dlq-" + oldDay));
        }
    }

    @Test
    @DisplayName("Secrets in the failed payload and reason are not persisted in clear text")
    void redactsSecretsFromFallbackStore() throws Exception {
        service = new DeadLetterService(properties, producerTemplate, new SimpleMeterRegistry(),
                "redact", 512, 7);
        String body = "{\"eventType\":\"ORDER\",\"password\":\"hunter2\",\"token\":\"secret-token\"}";

        assertThat(service.storeFallback(exchange("secret-1", "events.a", "ORDER", body),
                new IllegalStateException("Authorization: Bearer secret-token"))).isTrue();

        String stored = Files.readString(firstFallbackFile());
        assertThat(stored).doesNotContain("hunter2").doesNotContain("secret-token");
        assertThat(service.list(10).get(0).getBody()).doesNotContain("hunter2");
    }

    private Path firstFallbackFile() throws Exception {
        try (Stream<Path> files = Files.list(tempDir)) {
            return files.findFirst().orElseThrow();
        }
    }

    private Exchange exchange(String correlationId, String topic, String eventType, String body) {
        Exchange exchange = new DefaultExchange(new org.apache.camel.impl.DefaultCamelContext());
        exchange.getIn().setHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, correlationId);
        exchange.getIn().setHeader(KafkaConstants.TOPIC, topic);
        exchange.getIn().setHeader(KafkaProducerRoute.HEADER_EVENT_TYPE, eventType);
        exchange.getIn().setBody(body);
        return exchange;
    }
}
