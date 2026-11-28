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

import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.DeadLetterProperties;
import com.example.camelkafka.route.KafkaProducerRoute;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Durable fallback for dead-letter deliveries.
 *
 * <p>The primary DLQ route retries the configured endpoint. If that endpoint is
 * unavailable (typically because the broker is down at the same time), the
 * exchange is appended to an hourly append-only file instead of being dropped.
 * Files can be inspected and replayed through the admin API.</p>
 */
@Service
public class DeadLetterService {

    /** Micrometer counter for exchanges persisted to the fallback store. */
    public static final String METRIC_DLQ_FALLBACK = "camel.kafka.dlq.fallback";

    /** Micrometer counter for DLQ failures that could not be persisted. */
    public static final String METRIC_DLQ_LOST = "camel.kafka.dlq.lost";

    private static final Logger LOG = LoggerFactory.getLogger(DeadLetterService.class);
    private static final DateTimeFormatter HOUR_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd-HH").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DAY_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final String FIELD_SEPARATOR = "\t";
    private static final int MAX_REPLAY = 1000;

    private final DeadLetterProperties properties;
    private final ProducerTemplate producerTemplate;
    private final Counter fallbackCounter;
    private final Counter lostCounter;
    private final Object fileLock = new Object();

    /**
     * Creates the fallback service.
     *
     * @param properties fallback settings
     * @param producerTemplate producer used for replay
     * @param meterRegistry registry for DLQ counters
     */
    public DeadLetterService(DeadLetterProperties properties, ProducerTemplate producerTemplate,
                             MeterRegistry meterRegistry) {
        this.properties = properties;
        this.producerTemplate = producerTemplate;
        this.fallbackCounter = Counter.builder(METRIC_DLQ_FALLBACK)
                .description("Dead-letter exchanges persisted to the local fallback store")
                .register(meterRegistry);
        this.lostCounter = Counter.builder(METRIC_DLQ_LOST)
                .description("Dead-letter exchanges that could not be persisted")
                .register(meterRegistry);
    }

    /**
     * Sends a copy of a failed exchange to the DLQ route.
     *
     * <p>The copy keeps the original exchange's exception intact so the
     * publishing caller still receives the failure. If the DLQ route cannot be
     * entered at all, the exchange is persisted directly to the fallback
     * store.</p>
     *
     * @param exchange failed exchange
     */
    public void sendToDlq(Exchange exchange) {
        try {
            producerTemplate.send(KafkaProducerRoute.DIRECT_DLQ_URI, exchange.copy());
        } catch (RuntimeException ex) {
            LOG.error("dlq_route_dispatch_failed correlationId={} reason={}",
                    correlation(exchange), ex.getMessage(), ex);
            storeFallback(exchange, ex);
        }
    }

    /**
     * Persists a failed exchange when the configured DLQ endpoint is
     * unavailable.
     *
     * @param exchange failed exchange
     * @param cause delivery failure
     * @return {@code true} when the exchange was persisted
     */
    public boolean storeFallback(Exchange exchange, Throwable cause) {
        if (!properties.isFallbackEnabled()) {
            lostCounter.increment();
            LOG.error("dlq_fallback_disabled correlationId={} reason={}",
                    correlation(exchange), cause == null ? "unknown" : cause.getMessage());
            return false;
        }
        try {
            String line = serialize(exchange, cause);
            Path directory = Path.of(properties.getFallbackDirectory()).toAbsolutePath().normalize();
            Files.createDirectories(directory);
            Path file = directory.resolve("dlq-" + HOUR_FORMAT.format(Instant.now()) + ".jsonl");
            synchronized (fileLock) {
                Files.writeString(file, line + System.lineSeparator(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                prune(directory);
            }
            fallbackCounter.increment();
            LOG.warn("dlq_fallback_stored correlationId={} file={}", correlation(exchange), file);
            return true;
        } catch (IOException | RuntimeException ex) {
            lostCounter.increment();
            LOG.error("dlq_fallback_failed correlationId={} reason={}", correlation(exchange), ex.getMessage(), ex);
            return false;
        }
    }

    /**
     * Lists retained fallback entries, newest first.
     *
     * @param limit maximum entries to return
     * @return parsed entries
     */
    public List<DlqEntry> list(int limit) {
        int capped = Math.max(1, Math.min(limit, MAX_REPLAY));
        List<DlqEntry> entries = new ArrayList<>();
        for (Path file : fallbackFiles()) {
            try {
                List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
                for (int index = lines.size() - 1; index >= 0 && entries.size() < capped; index--) {
                    DlqEntry entry = parse(lines.get(index), file);
                    if (entry != null) {
                        entries.add(entry);
                    }
                }
            } catch (IOException ex) {
                LOG.warn("dlq_list_failed file={} reason={}", file, ex.getMessage());
            }
            if (entries.size() >= capped) {
                break;
            }
        }
        return entries;
    }

    /**
     * Replays retained fallback entries through the normal publishing route.
     *
     * @param limit maximum entries to replay
     * @return number of entries replayed
     */
    public int replay(int limit) {
        int capped = Math.max(1, Math.min(limit, MAX_REPLAY));
        int replayed = 0;
        for (Path file : fallbackFiles()) {
            List<String> lines = new ArrayList<>();
            try {
                lines.addAll(Files.readAllLines(file, StandardCharsets.UTF_8));
            } catch (IOException ex) {
                LOG.warn("dlq_replay_read_failed file={} reason={}", file, ex.getMessage());
                continue;
            }
            List<String> remaining = new ArrayList<>();
            for (String line : lines) {
                if (replayed >= capped) {
                    remaining.add(line);
                    continue;
                }
                DlqEntry entry = parse(line, file);
                if (entry == null) {
                    continue;
                }
                try {
                    publish(entry);
                    replayed++;
                } catch (RuntimeException ex) {
                    LOG.warn("dlq_replay_failed correlationId={} reason={}",
                            entry.getCorrelationId(), ex.getMessage());
                    remaining.add(line);
                }
            }
            rewrite(file, remaining);
        }
        LOG.info("dlq_replay_completed replayed={}", replayed);
        return replayed;
    }

    /**
     * Replays a single entry.
     *
     * @param entry entry to replay
     */
    public void publish(DlqEntry entry) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, entry.getTopic());
        headers.put(KafkaProducerRoute.HEADER_CORRELATION_ID, entry.getCorrelationId());
        if (entry.getEventType() != null) {
            headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, entry.getEventType());
        }
        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, entry.getBody(), headers);
    }

    private void rewrite(Path file, List<String> remaining) {
        try {
            if (remaining.isEmpty()) {
                Files.deleteIfExists(file);
            } else {
                Files.write(file, remaining, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }
        } catch (IOException ex) {
            LOG.warn("dlq_replay_rewrite_failed file={} reason={}", file, ex.getMessage());
        }
    }

    private String serialize(Exchange exchange, Throwable cause) {
        String correlationId = correlation(exchange);
        String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
        String eventType = exchange.getIn().getHeader(KafkaProducerRoute.HEADER_EVENT_TYPE, String.class);
        String body = exchange.getIn().getBody(String.class);
        String encodedBody = Base64.getEncoder().encodeToString(
                (body == null ? "" : body).getBytes(StandardCharsets.UTF_8));
        String reason = cause == null ? "unknown" : String.valueOf(cause.getMessage());
        return String.join(FIELD_SEPARATOR,
                String.valueOf(System.currentTimeMillis()),
                sanitize(correlationId),
                sanitize(topic),
                sanitize(eventType),
                sanitize(reason),
                encodedBody);
    }

    private DlqEntry parse(String line, Path file) {
        String[] fields = line.split(FIELD_SEPARATOR, 6);
        if (fields.length < 6) {
            return null;
        }
        String body;
        try {
            body = new String(Base64.getDecoder().decode(fields[5]), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            return null;
        }
        return new DlqEntry(fileName(file), Long.parseLong(fields[0]),
                fields[1], fields[2], fields[3], fields[4], body);
    }

    private List<Path> fallbackFiles() {
        Path directory = Path.of(properties.getFallbackDirectory()).toAbsolutePath().normalize();
        if (!Files.isDirectory(directory)) {
            return List.of();
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "dlq-*.jsonl")) {
            stream.forEach(files::add);
        } catch (IOException ex) {
            LOG.warn("dlq_directory_list_failed directory={} reason={}", directory, ex.getMessage());
        }
        files.sort(Comparator.comparing(DeadLetterService::fileName).reversed());
        return files;
    }

    private void prune(Path directory) throws IOException {
        String today = DAY_FORMAT.format(Instant.now());
        List<Path> todayFiles = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "dlq-" + today + "-*.jsonl")) {
            stream.forEach(todayFiles::add);
        }
        if (todayFiles.size() <= properties.getMaxFilesPerDay()) {
            return;
        }
        todayFiles.sort(Comparator.comparing(DeadLetterService::fileName));
        int remove = todayFiles.size() - properties.getMaxFilesPerDay();
        for (int index = 0; index < remove; index++) {
            Files.deleteIfExists(todayFiles.get(index));
            LOG.warn("dlq_fallback_pruned file={}", todayFiles.get(index));
        }
    }

    private static String fileName(Path path) {
        Path name = path.getFileName();
        return name == null ? path.toString() : name.toString();
    }

    private String correlation(Exchange exchange) {
        String correlationId = exchange.getIn().getHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, String.class);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = MDC.get(MdcKeys.CORRELATION_ID);
        }
        return correlationId == null || correlationId.isBlank() ? "unknown" : correlationId;
    }

    private String sanitize(String value) {
        if (value == null) {
            return "";
        }
        return value.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    /**
     * One retained dead-letter entry.
     */
    public static final class DlqEntry {

        private final String file;
        private final long timestamp;
        private final String correlationId;
        private final String topic;
        private final String eventType;
        private final String reason;
        private final String body;

        /**
         * Creates an entry.
         *
         * @param file fallback file name
         * @param timestamp persistence timestamp
         * @param correlationId correlation identifier
         * @param topic original topic
         * @param eventType event type
         * @param reason failure reason
         * @param body original payload
         */
        public DlqEntry(String file, long timestamp, String correlationId, String topic,
                        String eventType, String reason, String body) {
            this.file = file;
            this.timestamp = timestamp;
            this.correlationId = correlationId;
            this.topic = topic;
            this.eventType = eventType;
            this.reason = reason;
            this.body = body;
        }

        /**
         * Returns the source file name.
         *
         * @return file name
         */
        public String getFile() {
            return file;
        }

        /**
         * Returns the persistence timestamp.
         *
         * @return epoch milliseconds
         */
        public long getTimestamp() {
            return timestamp;
        }

        /**
         * Returns the correlation identifier.
         *
         * @return correlation identifier
         */
        public String getCorrelationId() {
            return correlationId;
        }

        /**
         * Returns the original topic.
         *
         * @return topic
         */
        public String getTopic() {
            return topic;
        }

        /**
         * Returns the event type.
         *
         * @return event type
         */
        public String getEventType() {
            return eventType;
        }

        /**
         * Returns the failure reason.
         *
         * @return reason
         */
        public String getReason() {
            return reason;
        }

        /**
         * Returns the original payload.
         *
         * @return payload text
         */
        public String getBody() {
            return body;
        }
    }
}
