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

import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.DeadLetterService;
import com.example.camelkafka.support.DeadLetterServiceTestSupport;
import org.apache.camel.Exchange;
import org.apache.camel.component.kafka.KafkaConstants;
import org.mockito.ArgumentCaptor;
import org.slf4j.MDC;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@DisplayName("Unit Tests - DeadLetterService fallback")
class DeadLetterServiceTest extends DeadLetterServiceTestSupport {

    @Test
    @DisplayName("Persists a failed exchange and exposes it for inspection")
    void storesAndListsFallback() {
        boolean stored = service.storeFallback(exchange("corr-1", "events.orders", "ORDER", "{\"id\":1}"),
                new IllegalStateException("broker down"));

        assertThat(stored).isTrue();
        assertThat(service.list(10)).singleElement().satisfies(entry -> {
            assertThat(entry.getCorrelationId()).isEqualTo("corr-1");
            assertThat(entry.getTopic()).isEqualTo("events.orders");
            assertThat(entry.getEventType()).isEqualTo("ORDER");
            assertThat(entry.getReason()).contains("broker down");
            assertThat(entry.getBody()).isEqualTo("{\"id\":1}");
        });
    }

    @Test
    @DisplayName("Replays persisted entries and removes them from the store")
    void replaysFallback() {
        service.storeFallback(exchange("corr-2", "events.payments", "PAYMENT", "{\"id\":2}"),
                new IllegalStateException("outage"));

        int replayed = service.replay(10);

        assertThat(replayed).isEqualTo(1);
        verify(producerTemplate).sendBodyAndHeaders(eq(KafkaProducerRoute.DIRECT_PUBLISH_URI),
                eq("{\"id\":2}"), anyMap());
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Keeps entries when replay fails")
    void keepsEntriesWhenReplayFails() {
        service.storeFallback(exchange("corr-3", "events.users", "USER", "{}"),
                new IllegalStateException("outage"));
        doThrow(new IllegalStateException("still down"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        assertThat(service.replay(10)).isZero();
        assertThat(service.list(10)).hasSize(1);
    }

    @Test
    @DisplayName("Reports data loss when the fallback is disabled")
    void disabledFallbackReturnsFalse() {
        properties.setFallbackEnabled(false);

        assertThat(service.storeFallback(exchange("corr-4", "events.users", "USER", "{}"), null)).isFalse();
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Caps inspection results and ignores malformed lines")
    void capsAndIgnoresMalformedLines() throws Exception {
        service.storeFallback(exchange("corr-5", "events.a", "A", "{}"), null);
        service.storeFallback(exchange("corr-6", "events.b", "B", "{}"), null);
        java.nio.file.Path file = java.nio.file.Files.list(tempDir).findFirst().orElseThrow();
        java.nio.file.Files.writeString(file, "not-a-valid-line" + System.lineSeparator(),
                java.nio.file.StandardOpenOption.APPEND);

        assertThat(service.list(1)).hasSize(1);
        assertThat(service.list(100)).hasSize(2);
    }

    @Test
    @DisplayName("Reports failure when the fallback directory cannot be written")
    void reportsUnwritableDirectory() throws Exception {
        java.nio.file.Path file = tempDir.resolve("not-a-directory");
        java.nio.file.Files.writeString(file, "x");
        properties.setFallbackDirectory(file.toString());

        assertThat(service.storeFallback(exchange("corr-7", "events.a", "A", "{}"), null)).isFalse();
    }

    @Test
    @DisplayName("Replay limit leaves the remaining entries in place")
    void replayLimit() {
        service.storeFallback(exchange("corr-8", "events.a", "A", "{}"), null);
        service.storeFallback(exchange("corr-9", "events.b", "B", "{}"), null);

        assertThat(service.replay(1)).isEqualTo(1);
        assertThat(service.list(10)).hasSize(1);
    }

    @Test
    @DisplayName("Prunes hourly files beyond the per-day cap")
    void prunesFiles() throws Exception {
        java.time.format.DateTimeFormatter day =
                java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd").withZone(java.time.ZoneOffset.UTC);
        String today = day.format(java.time.Instant.now());
        java.nio.file.Files.writeString(tempDir.resolve("dlq-" + today + "-00.jsonl"), "");
        java.nio.file.Files.writeString(tempDir.resolve("dlq-" + today + "-01.jsonl"), "");
        properties.setMaxFilesPerDay(1);

        service.storeFallback(exchange("corr-10", "events.a", "A", "{}"), null);

        try (java.util.stream.Stream<java.nio.file.Path> files = java.nio.file.Files.list(tempDir)) {
            assertThat(files.filter(path -> path.getFileName().toString().startsWith("dlq-" + today)))
                    .hasSizeLessThanOrEqualTo(1);
        }
    }

    @Test
    @DisplayName("Ignores malformed base64 payloads during inspection")
    void ignoresMalformedPayload() throws Exception {
        java.nio.file.Files.writeString(tempDir.resolve("dlq-20260101-00.jsonl"),
                "1\tcid\tevents.a\tA\treason\t%%%not-base64%%%" + System.lineSeparator());
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Reports an empty store when the directory is missing or not a directory")
    void missingDirectory() throws Exception {
        java.nio.file.Path file = tempDir.resolve("regular-file");
        java.nio.file.Files.writeString(file, "x");
        properties.setFallbackDirectory(file.toString());
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Uses the live DLQ route when it is available")
    void usesLiveDlqRoute() {
        Exchange failed = exchange("corr-live", "events.a", "ORDER", "{}");

        service.sendToDlq(failed);

        verify(producerTemplate).send(eq(KafkaProducerRoute.DIRECT_DLQ_URI), any(Exchange.class));
        assertThat(service.list(10)).isEmpty();
    }

    @Test
    @DisplayName("Falls back to the MDC correlation id when the exchange has none")
    void fallsBackToMdcCorrelationId() {
        MDC.put("correlationId", "mdc-correlation");
        try {
            Exchange failed = exchange("   ", "events.a", "ORDER", "{}");

            assertThat(service.storeFallback(failed, null)).isTrue();

            assertThat(service.list(10)).singleElement()
                    .extracting(DeadLetterService.DlqEntry::getCorrelationId)
                    .isEqualTo("mdc-correlation");
        } finally {
            MDC.remove("correlationId");
        }
    }

    @Test
    @DisplayName("Sanitizes control characters and tolerates missing optional fields")
    void sanitizesFieldsAndToleratesMissingValues() {
        Exchange failed = exchange("corr-sanitize", "events.a", null, null);

        assertThat(service.storeFallback(failed,
                new IllegalStateException("bad\nvalue\twith\rcontrols"))).isTrue();

        assertThat(service.list(10)).singleElement().satisfies(entry -> {
            assertThat(entry.getEventType()).isEmpty();
            assertThat(entry.getBody()).isEmpty();
            assertThat(entry.getReason()).doesNotContain("\n", "\t", "\r");
        });
    }

    @Test
    @DisplayName("Preserves the event type and partition key when publishing a retained entry")
    void replayPreservesKeyAndEventType() {
        Exchange failed = exchange("corr-key", "events.orders", "ORDER", "{\"id\":7}");
        failed.getIn().setHeader(KafkaConstants.KEY, "ORD-7");
        assertThat(service.storeFallback(failed, null)).isTrue();

        DeadLetterService.DlqEntry entry = service.list(10).get(0);
        assertThat(entry.getPartitionKey()).isEqualTo("ORD-7");
        service.publish(entry);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, Object>> headers = ArgumentCaptor.forClass(Map.class);
        verify(producerTemplate).sendBodyAndHeaders(eq(KafkaProducerRoute.DIRECT_PUBLISH_URI),
                eq("{\"id\":7}"), headers.capture());
        assertThat(headers.getValue())
                .containsEntry(KafkaConstants.KEY, "ORD-7")
                .containsEntry(KafkaProducerRoute.HEADER_EVENT_TYPE, "ORDER");
    }

    @Test
    @DisplayName("Replays the oldest fallback file first")
    void replaysOldestFileFirst() throws Exception {
        java.nio.file.Files.writeString(tempDir.resolve("dlq-20260101-00.jsonl"),
                fallbackLine("old", "old-body"), java.nio.charset.StandardCharsets.UTF_8);
        java.nio.file.Files.writeString(tempDir.resolve("dlq-20260102-00.jsonl"),
                fallbackLine("new", "new-body"), java.nio.charset.StandardCharsets.UTF_8);

        assertThat(service.replay(10)).isEqualTo(2);

        ArgumentCaptor<String> bodies = ArgumentCaptor.forClass(String.class);
        verify(producerTemplate, times(2)).sendBodyAndHeaders(eq(KafkaProducerRoute.DIRECT_PUBLISH_URI),
                bodies.capture(), anyMap());
        assertThat(bodies.getAllValues()).containsExactly("old-body", "new-body");
    }

    @Test
    @DisplayName("A prune failure does not mark a persisted entry as lost")
    void pruneFailureDoesNotReportDataLoss() throws Exception {
        java.nio.file.Path stubborn = tempDir.resolve("dlq-20200101-00.jsonl");
        java.nio.file.Files.createDirectories(stubborn);
        java.nio.file.Files.writeString(stubborn.resolve("keep"), "x");

        assertThat(service.storeFallback(exchange("corr-prune", "events.a", "A", "{}"), null)).isTrue();
        assertThat(service.list(10)).hasSize(1);
    }

    @Test
    @DisplayName("Bounds list and replay scans by total bytes")
    void boundsScansByBytes() throws Exception {
        java.nio.file.Files.writeString(tempDir.resolve("dlq-20260101-00.jsonl"),
                "x".repeat(8 * 1024 * 1024 + 16), java.nio.charset.StandardCharsets.UTF_8);

        assertThat(service.list(10)).isEmpty();
        assertThat(service.replay(10)).isZero();
    }

    @Test
    @DisplayName("Publishes legacy entries without optional event type or partition key")
    void publishesEntryWithoutOptionalMetadata() {
        DeadLetterService.DlqEntry entry = new DeadLetterService.DlqEntry(
                "dlq-20260101-00.jsonl", 1L, "cid", "events.orders", null, "reason", "body", " ");

        service.publish(entry);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, Object>> headers = ArgumentCaptor.forClass(Map.class);
        verify(producerTemplate).sendBodyAndHeaders(eq(KafkaProducerRoute.DIRECT_PUBLISH_URI),
                eq("body"), headers.capture());
        assertThat(headers.getValue())
                .doesNotContainKey(KafkaProducerRoute.HEADER_EVENT_TYPE)
                .doesNotContainKey(KafkaConstants.KEY);
    }

    @Test
    @DisplayName("Parses legacy six-field records and unknown correlations")
    void parsesLegacyRecordsAndUnknownCorrelation() throws Exception {
        java.nio.file.Files.writeString(tempDir.resolve("dlq-20260101-00.jsonl"),
                "1\tcid\tevents.orders\tORDER\treason\t"
                        + Base64.getEncoder().encodeToString("legacy".getBytes(StandardCharsets.UTF_8))
                        + System.lineSeparator(), java.nio.charset.StandardCharsets.UTF_8);

        assertThat(service.list(10)).singleElement().satisfies(entry -> {
            assertThat(entry.getPartitionKey()).isNull();
            assertThat(entry.getBody()).isEqualTo("legacy");
        });

        Exchange noCorrelation = exchange(null, "events.a", "A", "{}");
        assertThat(service.storeFallback(noCorrelation, null)).isTrue();
        assertThat(service.list(10)).anySatisfy(entry ->
                assertThat(entry.getCorrelationId()).isEqualTo("unknown"));
    }

    @Test
    @DisplayName("Quarantines entries that repeatedly fail replay")
    void quarantinesRepeatedReplayFailures() {
        service.storeFallback(exchange("corr-quarantine", "events.a", "A", "{}"),
                new IllegalStateException("outage"));
        doThrow(new IllegalStateException("still down"))
                .when(producerTemplate).sendBodyAndHeaders(anyString(), any(), anyMap());

        assertThat(service.replay(10)).isZero();
        assertThat(service.replay(10)).isZero();
        assertThat(service.replay(10)).isZero();
        assertThat(service.replay(10)).isZero();

        verify(producerTemplate, times(3))
                .sendBodyAndHeaders(anyString(), any(), anyMap());
    }

    private static String fallbackLine(String correlationId, String body) {
        return String.join("\t", "1", correlationId, "events.orders", "ORDER", "reason",
                Base64.getEncoder().encodeToString(body.getBytes(StandardCharsets.UTF_8)), "key");
    }

}
