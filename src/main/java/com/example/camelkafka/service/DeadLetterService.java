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
import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.DeadLetterProperties;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.security.SensitiveDataSanitizer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Durable fallback for dead-letter deliveries.
 *
 * <p>The primary DLQ route retries the configured endpoint. If that endpoint is
 * unavailable (typically because the broker is down at the same time), the
 * exchange is appended to an hourly append-only file instead of being dropped.
 * Files can be inspected and replayed through the admin API.</p>
 *
 * <p>Writes and replay rewrites share one lock; inspection streams lines
 * rather than loading whole files, and malformed lines are skipped. Replay is
 * serialized so concurrent admin requests cannot publish the same entries
 * twice, snapshots its candidates under the lock, performs Kafka I/O
 * <em>without</em> holding the lock, and then briefly re-acquires it to remove
 * exactly the lines that were actually published (a compare-and-swap style
 * rewrite). Concurrent appends therefore never block for the duration of a
 * replay and are never discarded by it. Payloads are stored as base64 for safe
 * transport encoding (base64 is <em>not</em> encryption); admin inspection
 * applies a configurable redaction/truncation policy while replay continues to
 * use the original stored payload.</p>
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
    private static final long MAX_LIST_BYTES = 8L * 1024 * 1024;
    private static final long MAX_REPLAY_BYTES = 8L * 1024 * 1024;
    private static final int DEFAULT_MAX_PAYLOAD_CHARS = 512;
    private static final int DEFAULT_RETENTION_DAYS = 7;
    private static final String DEFAULT_PAYLOAD_EXPOSURE = "truncate";
    private static final String REDACTED_BODY = "[REDACTED]";
    private static final long PRUNE_INTERVAL_MS = 60_000L;
    private static final long REPLAY_BUDGET_MS = 30_000L;
    private static final int MAX_REPLAY_ATTEMPTS = 3;
    private static final long REPLAY_COOLDOWN_MS = 300_000L;
    private static final int MAX_TRACKED_REPLAY_FAILURES = 1_000;

    private final DeadLetterProperties properties;
    private final ProducerTemplate producerTemplate;
    private final Counter fallbackCounter;
    private final Counter lostCounter;
    private final Object fileLock = new Object();
    private final Object replayLock = new Object();
    private final PayloadExposure payloadExposure;
    private final int maxPayloadChars;
    private final int retentionDays;
    private volatile long lastPruneAt;
    private final Map<String, ReplayFailure> replayFailures = new HashMap<>();

    /**
     * Creates the fallback service with the secure default exposure policy.
     *
     * <p>Outside Spring, the same settings can be supplied as system properties
     * named {@code app.dlq.payload-exposure}, {@code app.dlq.max-payload-chars}
     * and {@code app.dlq.retention-days}.</p>
     *
     * @param properties fallback settings
     * @param producerTemplate producer used for replay
     * @param meterRegistry registry for DLQ counters
     */
    public DeadLetterService(DeadLetterProperties properties, ProducerTemplate producerTemplate,
                             MeterRegistry meterRegistry) {
        this(properties, producerTemplate, meterRegistry,
                System.getProperty("app.dlq.payload-exposure", DEFAULT_PAYLOAD_EXPOSURE),
                Integer.getInteger("app.dlq.max-payload-chars", DEFAULT_MAX_PAYLOAD_CHARS),
                Integer.getInteger("app.dlq.retention-days", DEFAULT_RETENTION_DAYS));
    }

    /**
     * Creates the fallback service with externalized exposure and retention settings.
     *
     * @param properties fallback settings
     * @param producerTemplate producer used for replay
     * @param meterRegistry registry for DLQ counters
     * @param exposure payload exposure policy ({@code full}, {@code truncate} or {@code redact})
     * @param maxPayloadChars maximum payload characters returned by inspection
     * @param retentionDays number of days of fallback files retained
     */
    @Autowired
    public DeadLetterService(DeadLetterProperties properties, ProducerTemplate producerTemplate,
                             MeterRegistry meterRegistry,
                             @Value("${app.dlq.payload-exposure:truncate}") String exposure,
                             @Value("${app.dlq.max-payload-chars:512}") int maxPayloadChars,
                             @Value("${app.dlq.retention-days:7}") int retentionDays) {
        this.properties = properties;
        this.producerTemplate = producerTemplate;
        this.fallbackCounter = Counter.builder(METRIC_DLQ_FALLBACK)
                .description("Dead-letter exchanges persisted to the local fallback store")
                .register(meterRegistry);
        this.lostCounter = Counter.builder(METRIC_DLQ_LOST)
                .description("Dead-letter exchanges that could not be persisted")
                .register(meterRegistry);
        this.payloadExposure = parseExposure(exposure);
        this.maxPayloadChars = Math.max(1, maxPayloadChars);
        this.retentionDays = Math.max(1, retentionDays);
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
            Exchange failed = exchange.copy();
            // Never let a stale producer override route the DLQ copy back to
            // the original destination.
            failed.getIn().removeHeader(KafkaConstants.OVERRIDE_TOPIC);
            producerTemplate.send(KafkaProducerRoute.DIRECT_DLQ_URI, failed);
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
            }
            fallbackCounter.increment();
            LOG.warn("dlq_fallback_stored correlationId={} file={}", correlation(exchange), file);
            pruneIfDue(directory);
            return true;
        } catch (IOException | RuntimeException ex) {
            lostCounter.increment();
            LOG.error("dlq_fallback_failed correlationId={} reason={}", correlation(exchange), ex.getMessage(), ex);
            return false;
        }
    }

    private void pruneIfDue(Path directory) {
        long now = System.currentTimeMillis();
        if (now - lastPruneAt < PRUNE_INTERVAL_MS) {
            return;
        }
        lastPruneAt = now;
        try {
            synchronized (fileLock) {
                prune(directory);
            }
        } catch (IOException | RuntimeException ex) {
            // A failed cleanup must not mark an already-persisted entry lost.
            LOG.warn("dlq_prune_failed directory={} reason={}", directory, ex.getMessage());
        }
    }

    /**
     * Lists retained fallback entries, newest first.
     *
     * <p>Lines are streamed and only the bounded result set is kept in memory.
     * Returned payloads are redacted or truncated according to the configured
     * exposure policy.</p>
     *
     * @param limit maximum entries to return
     * @return parsed entries
     */
    public List<DlqEntry> list(int limit) {
        int capped = Math.max(1, Math.min(limit, MAX_REPLAY));
        List<DlqEntry> entries = new ArrayList<>();
        // Files are append-only and parse() drops a partially written trailing
        // line, so inspection can stream without holding the write lock.
        long bytes = 0;
        for (Path file : fallbackFiles()) {
            Deque<DlqEntry> tail = new ArrayDeque<>(Math.min(capped, 64));
            try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
                Iterator<String> iterator = lines.iterator();
                while (iterator.hasNext() && bytes < MAX_LIST_BYTES) {
                    String line = iterator.next();
                    bytes += line.length() + 1L;
                    DlqEntry entry = parse(line, file);
                    if (entry != null) {
                        tail.addLast(entry);
                        if (tail.size() > capped) {
                            tail.removeFirst();
                        }
                    }
                }
            } catch (IOException | UncheckedIOException ex) {
                LOG.warn("dlq_list_failed file={} reason={}", file, ex.getMessage());
            }
            Iterator<DlqEntry> newestFirst = tail.descendingIterator();
            while (newestFirst.hasNext() && entries.size() < capped) {
                entries.add(expose(newestFirst.next()));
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
     * <p>Candidates are copied under the file lock; the (potentially slow)
     * Kafka publishes then run without the lock so concurrent fallback writes
     * are not blocked. The lock is re-acquired only long enough to remove the
     * exact lines that were published. Entries appended while publishing are
     * preserved, and entries changed or removed by another writer are never
     * deleted by this pass. A failed publish is logged and its line is kept for
     * a later attempt; it is never re-persisted into the store being replayed.</p>
     *
     * @param limit maximum entries to replay
     * @return number of entries replayed
     */
    public int replay(int limit) {
        // Serializing replay prevents two concurrent admin requests from
        // snapshotting and publishing the same entries twice.
        synchronized (replayLock) {
            return replayLocked(limit);
        }
    }

    private int replayLocked(int limit) {
        int capped = Math.max(1, Math.min(limit, MAX_REPLAY));
        long deadline = System.currentTimeMillis() + REPLAY_BUDGET_MS;
        List<ReplayCandidate> candidates;
        synchronized (fileLock) {
            candidates = snapshot(capped);
        }

        Map<Path, List<String>> replayedLines = new HashMap<>();
        int replayed = 0;
        for (ReplayCandidate candidate : candidates) {
            if (System.currentTimeMillis() > deadline) {
                LOG.warn("dlq_replay_budget_exhausted processed={}", replayed);
                break;
            }
            try {
                publish(candidate.entry());
                replayed++;
                replayFailures.remove(fingerprint(candidate.line()));
                replayedLines.computeIfAbsent(candidate.file(), ignored -> new ArrayList<>())
                        .add(candidate.line());
            } catch (RuntimeException ex) {
                recordReplayFailure(candidate.line());
                LOG.warn("dlq_replay_failed correlationId={} reason={}",
                        candidate.entry().getCorrelationId(), ex.getMessage());
            }
        }
        if (!replayedLines.isEmpty()) {
            synchronized (fileLock) {
                replayedLines.forEach(DeadLetterService::removeReplayed);
            }
        }
        LOG.info("dlq_replay_completed replayed={}", replayed);
        return replayed;
    }

    private List<ReplayCandidate> snapshot(int cap) {
        List<ReplayCandidate> candidates = new ArrayList<>();
        // Drain oldest files first; otherwise a permanently failing head batch
        // can keep consuming the replay budget and starve older entries.
        List<Path> files = new ArrayList<>(fallbackFiles());
        Collections.reverse(files);
        long bytes = 0;
        for (Path file : files) {
            try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
                Iterator<String> iterator = lines.iterator();
                while (iterator.hasNext() && candidates.size() < cap && bytes < MAX_REPLAY_BYTES) {
                    String line = iterator.next();
                    bytes += line.length() + 1L;
                    DlqEntry entry = parse(line, file);
                    if (entry != null && isReplayable(line)) {
                        candidates.add(new ReplayCandidate(file, line, entry));
                    }
                }
            } catch (IOException | UncheckedIOException ex) {
                LOG.warn("dlq_replay_snapshot_failed file={} reason={}", file, ex.getMessage());
            }
            if (candidates.size() >= cap) {
                break;
            }
        }
        return candidates;
    }

    private static void removeReplayed(Path file, List<String> lines) {
        if (!Files.isRegularFile(file)) {
            return;
        }
        Path parent = file.getParent();
        if (parent == null) {
            LOG.warn("dlq_replay_rewrite_failed file={} reason=no-parent", file);
            return;
        }
        Map<String, Integer> remaining = new HashMap<>();
        for (String line : lines) {
            remaining.merge(line, 1, Integer::sum);
        }
        Path temporary = null;
        boolean promoted = false;
        try {
            temporary = Files.createTempFile(parent, "dlq-replay-", ".tmp");
            int removed = 0;
            try (Stream<String> current = Files.lines(file, StandardCharsets.UTF_8);
                 BufferedWriter writer = Files.newBufferedWriter(temporary, StandardCharsets.UTF_8,
                         StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
                Iterator<String> iterator = current.iterator();
                while (iterator.hasNext()) {
                    String line = iterator.next();
                    Integer count = remaining.get(line);
                    if (count != null && count > 0) {
                        remaining.put(line, count - 1);
                        removed++;
                        continue;
                    }
                    writer.write(line);
                    writer.newLine();
                }
            }
            if (removed != lines.size()) {
                LOG.warn("dlq_replay_cas_mismatch file={} expected={} removed={}",
                        file, lines.size(), removed);
            }
            if (removed > 0) {
                if (Files.size(temporary) == 0L) {
                    Files.deleteIfExists(file);
                } else {
                    Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING);
                    promoted = true;
                }
            }
        } catch (IOException | UncheckedIOException ex) {
            LOG.warn("dlq_replay_rewrite_failed file={} reason={}", file, ex.getMessage());
        } finally {
            if (!promoted && temporary != null) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException ex) {
                    LOG.warn("dlq_replay_temp_cleanup_failed file={} reason={}", temporary, ex.getMessage());
                }
            }
        }
    }

    /**
     * Replays a single entry.
     *
     * <p>The replay marker tells the publishing route to record the failure but
     * not to dead-letter it again, so a failed replay cannot append the same
     * entry back into the file currently being replayed.</p>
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
        if (entry.getPartitionKey() != null && !entry.getPartitionKey().isBlank()) {
            headers.put(KafkaConstants.KEY, entry.getPartitionKey());
        }
        headers.put(EventHeaders.REPLAY_MARKER, Boolean.TRUE);
        producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, entry.getBody(), headers);
    }

    private String serialize(Exchange exchange, Throwable cause) {
        String correlationId = correlation(exchange);
        String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
        String eventType = exchange.getIn().getHeader(KafkaProducerRoute.HEADER_EVENT_TYPE, String.class);
        String partitionKey = exchange.getIn().getHeader(KafkaConstants.KEY, String.class);
        String body = exchange.getIn().getBody(String.class);
        String encodedBody = Base64.getEncoder().encodeToString(
                (body == null ? "" : body).getBytes(StandardCharsets.UTF_8));
        String reason = cause == null ? "unknown" : String.valueOf(cause.getMessage());
        return String.join(FIELD_SEPARATOR,
                String.valueOf(System.currentTimeMillis()),
                SensitiveDataSanitizer.sanitize(correlationId),
                SensitiveDataSanitizer.sanitize(topic),
                SensitiveDataSanitizer.sanitize(eventType),
                SensitiveDataSanitizer.sanitize(reason),
                encodedBody,
                partitionKey == null ? "" : SensitiveDataSanitizer.sanitize(partitionKey));
    }

    private DlqEntry parse(String line, Path file) {
        // Seven fields means the record carries the original partition key.
        // Older six-field records remain readable (key is simply absent).
        String[] fields = line.split(FIELD_SEPARATOR, 7);
        if (fields.length < 6) {
            return null;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(fields[0]);
        } catch (NumberFormatException ex) {
            LOG.warn("dlq_malformed_line file={} reason=timestamp", fileName(file));
            return null;
        }
        String body;
        try {
            body = new String(Base64.getDecoder().decode(fields[5]), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            LOG.warn("dlq_malformed_line file={} reason=payload", fileName(file));
            return null;
        }
        String partitionKey = fields.length == 7 && !fields[6].isBlank() ? fields[6] : null;
        return new DlqEntry(fileName(file), timestamp,
                fields[1], fields[2], fields[3], fields[4], body, partitionKey);
    }

    private DlqEntry expose(DlqEntry entry) {
        String body = entry.getBody();
        String exposed = switch (payloadExposure) {
            case FULL -> body;
            case REDACT -> REDACTED_BODY;
            case TRUNCATE -> body.length() > maxPayloadChars
                    ? body.substring(0, maxPayloadChars) + "... [truncated]" : body;
        };
        if (exposed.equals(body)) {
            return entry;
        }
        return new DlqEntry(entry.getFile(), entry.getTimestamp(), entry.getCorrelationId(),
                entry.getTopic(), entry.getEventType(), entry.getReason(), exposed,
                entry.getPartitionKey());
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
        try (DirectoryStream<Path> stale = Files.newDirectoryStream(directory, "dlq-replay-*.tmp")) {
            for (Path path : stale) {
                Files.deleteIfExists(path);
                LOG.warn("dlq_replay_temp_pruned file={}", fileName(path));
            }
        }
        Map<String, List<Path>> byDay = new TreeMap<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "dlq-*.jsonl")) {
            for (Path path : stream) {
                String name = fileName(path);
                if (name.length() >= 12) {
                    String day = name.substring(4, 12);
                    byDay.computeIfAbsent(day, ignored -> new ArrayList<>()).add(path);
                }
            }
        }
        LocalDate cutoff = LocalDate.now(ZoneOffset.UTC).minusDays(retentionDays);
        for (Map.Entry<String, List<Path>> dayFiles : byDay.entrySet()) {
            LocalDate day;
            try {
                day = LocalDate.parse(dayFiles.getKey(), DAY_FORMAT);
            } catch (DateTimeParseException ex) {
                LOG.warn("dlq_prune_skipped_unknown_day day={}", dayFiles.getKey());
                continue;
            }
            List<Path> files = dayFiles.getValue();
            files.sort(Comparator.comparing(DeadLetterService::fileName));
            int keep = day.isBefore(cutoff) ? 0 : properties.getMaxFilesPerDay();
            for (int index = 0; index < files.size() - keep; index++) {
                Files.deleteIfExists(files.get(index));
                LOG.warn("dlq_fallback_pruned file={}", files.get(index));
            }
        }
    }

    private static PayloadExposure parseExposure(String value) {
        try {
            return PayloadExposure.valueOf(value == null ? DEFAULT_PAYLOAD_EXPOSURE
                    : value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            LOG.warn("dlq_payload_exposure_invalid value={} fallback={}", value, DEFAULT_PAYLOAD_EXPOSURE);
            return PayloadExposure.TRUNCATE;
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

    private enum PayloadExposure {
        /** Return the full payload (only recommended with a trusted admin audience). */
        FULL,
        /** Return at most the configured number of payload characters. */
        TRUNCATE,
        /** Never return payload contents. */
        REDACT
    }

    private boolean isReplayable(String line) {
        ReplayFailure failure = replayFailures.get(fingerprint(line));
        if (failure == null) {
            return true;
        }
        if (System.currentTimeMillis() - failure.lastAttempt() >= REPLAY_COOLDOWN_MS) {
            replayFailures.remove(fingerprint(line));
            return true;
        }
        if (failure.attempts() >= MAX_REPLAY_ATTEMPTS) {
            LOG.debug("dlq_replay_quarantined attempts={} cooldownMs={}",
                    failure.attempts(), REPLAY_COOLDOWN_MS);
            return false;
        }
        return true;
    }

    private void recordReplayFailure(String line) {
        long now = System.currentTimeMillis();
        String fingerprint = fingerprint(line);
        ReplayFailure failure = replayFailures.get(fingerprint);
        int attempts = failure == null ? 1 : failure.attempts() + 1;
        replayFailures.put(fingerprint, new ReplayFailure(attempts, now));
        if (replayFailures.size() > MAX_TRACKED_REPLAY_FAILURES) {
            replayFailures.entrySet().removeIf(entry -> now - entry.getValue().lastAttempt() >= REPLAY_COOLDOWN_MS);
        }
    }

    private static String fingerprint(String line) {
        return UUID.nameUUIDFromBytes(line.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private record ReplayFailure(int attempts, long lastAttempt) {
    }

    private record ReplayCandidate(Path file, String line, DlqEntry entry) {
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
        private final String partitionKey;

        /**
         * Creates an entry without a retained partition key.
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
            this(file, timestamp, correlationId, topic, eventType, reason, body, null);
        }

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
         * @param partitionKey original Kafka partition key, or {@code null}
         */
        public DlqEntry(String file, long timestamp, String correlationId, String topic,
                        String eventType, String reason, String body, String partitionKey) {
            this.file = file;
            this.timestamp = timestamp;
            this.correlationId = correlationId;
            this.topic = topic;
            this.eventType = eventType;
            this.reason = reason;
            this.body = body;
            this.partitionKey = partitionKey;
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
         * Returns the payload exposed by the configured redaction policy.
         *
         * @return payload text
         */
        public String getBody() {
            return body;
        }

        /**
         * Returns the original Kafka partition key.
         *
         * @return partition key, or {@code null} for legacy entries
         */
        public String getPartitionKey() {
            return partitionKey;
        }
    }
}
