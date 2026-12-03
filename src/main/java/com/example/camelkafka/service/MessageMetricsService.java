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

import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.MessageMetric;
import com.example.camelkafka.security.SensitiveDataSanitizer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Maintains in-memory message-processing metrics and mirrors the key counters
 * into Micrometer.
 *
 * <p>The service keeps total counters, per-type and per-topic distributions, a
 * bounded recent-activity history and a rolling latency window for percentile
 * calculations. It is intentionally process-local; Prometheus metrics provide
 * the durable, cross-instance view.</p>
 */
@Service
public class MessageMetricsService {

    /** Maximum number of recent activity entries retained for the dashboard. */
    private static final int MAX_RECENT_HISTORY = 100;

    /** Maximum number of latency samples retained for percentile calculations. */
    private static final int MAX_LATENCY_SAMPLES = 500;

    /** Maximum number of distinct event types or topics retained for dashboards. */
    public static final int MAX_DISTRIBUTION_KEYS = 50;

    /** Bucket that absorbs values beyond the bounded distribution. */
    public static final String OVERFLOW_KEY = "__other__";

    /** Micrometer counter for successful Kafka publications. */
    public static final String METRIC_MESSAGES_SUCCEEDED = "camel.kafka.messages.succeeded";

    /** Micrometer counter for failed Kafka publications. */
    public static final String METRIC_MESSAGES_FAILED = "camel.kafka.messages.failed";

    /** Micrometer timer for Kafka publication duration. */
    public static final String METRIC_PUBLISH_DURATION = "camel.kafka.publish.duration";

    /** Micrometer gauge for total publish attempts. */
    public static final String METRIC_MESSAGES_TOTAL = "camel.kafka.messages.total";

    private static final Logger LOG = LoggerFactory.getLogger(MessageMetricsService.class);

    private final Instant startTime = Instant.now();
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalSucceeded = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);

    private final Map<String, AtomicLong> eventTypeCounts = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> topicCounts = new ConcurrentHashMap<>();
    private final Deque<MessageMetric> recentMessages = new ConcurrentLinkedDeque<>();
    private final List<Long> latencies = new ArrayList<>();

    /** Guards the bounded windows, distributions and reset so they stay consistent. */
    private final Object metricsLock = new Object();

    private final Counter successCounter;
    private final Counter failureCounter;
    private final Timer publishTimer;

    /**
     * Creates the metrics service and registers its Micrometer meters.
     *
     * @param meterRegistry registry that receives the counters, timer and gauge
     */
    public MessageMetricsService(MeterRegistry meterRegistry) {
        this.successCounter = Counter.builder(METRIC_MESSAGES_SUCCEEDED)
                .description("Total number of messages successfully routed to Kafka via Camel")
                .register(meterRegistry);

        this.failureCounter = Counter.builder(METRIC_MESSAGES_FAILED)
                .description("Total number of messages that failed routing to Kafka")
                .register(meterRegistry);

        this.publishTimer = Timer.builder(METRIC_PUBLISH_DURATION)
                .description("Duration taken to process and publish message to Kafka")
                // Prometheus alerts and Grafana panels use histogram_quantile,
                // which requires the _bucket series emitted by this option.
                .publishPercentileHistogram()
                .register(meterRegistry);

        meterRegistry.gauge(METRIC_MESSAGES_TOTAL, totalProcessed, AtomicLong::get);
        LOG.info("message_metrics_initialized historyLimit={} latencyWindow={}",
                MAX_RECENT_HISTORY, MAX_LATENCY_SAMPLES);
    }

    /**
     * Records a successful Kafka publication.
     *
     * @param correlationId correlation identifier
     * @param eventType business event type
     * @param topic target Kafka topic
     * @param key partition key
     * @param durationMs processing duration in milliseconds
     * @param payloadSize payload size in characters
     */
    public void recordSuccess(String correlationId, String eventType, String topic, String key,
                              long durationMs, int payloadSize) {
        synchronized (metricsLock) {
            totalProcessed.incrementAndGet();
            totalSucceeded.incrementAndGet();
            recordDetails(correlationId, eventType, topic, key, AppStatus.SUCCESS, durationMs, null, payloadSize);
        }

        successCounter.increment();
        publishTimer.record(durationMs, TimeUnit.MILLISECONDS);
        LOG.debug("message_metric_recorded status=SUCCESS correlationId={} eventType={} topic={} durationMs={}",
                correlationId, eventType, topic, durationMs);
    }

    /**
     * Records a failed Kafka publication.
     *
     * @param correlationId correlation identifier
     * @param eventType business event type
     * @param topic target Kafka topic
     * @param key partition key
     * @param durationMs processing duration in milliseconds
     * @param errorMessage failure reason
     * @param payloadSize payload size in characters
     */
    public void recordFailure(String correlationId, String eventType, String topic, String key,
                              long durationMs, String errorMessage, int payloadSize) {
        // The recent-activity list is exposed by the admin API, so even a
        // caller that bypasses PublishMetricsRecorder cannot leak credentials
        // through the dashboard. Full detail remains in the server-side log.
        String exposedError = errorMessage == null ? null : SensitiveDataSanitizer.sanitize(errorMessage);
        synchronized (metricsLock) {
            totalProcessed.incrementAndGet();
            totalFailed.incrementAndGet();
            recordDetails(correlationId, eventType, topic, key, AppStatus.FAILED, durationMs, exposedError, payloadSize);
        }

        failureCounter.increment();
        publishTimer.record(durationMs, TimeUnit.MILLISECONDS);
        LOG.warn("message_metric_recorded status=FAILED correlationId={} eventType={} topic={} durationMs={} reason={}",
                correlationId, eventType, topic, durationMs, errorMessage);
    }

    private void recordDetails(String correlationId, String eventType, String topic, String key,
                               String status, long durationMs, String errorMessage, int payloadSize) {
        synchronized (metricsLock) {
            if (eventType != null && !eventType.isBlank()) {
                incrementBounded(eventTypeCounts, eventType);
            }

            if (topic != null && !topic.isBlank()) {
                incrementBounded(topicCounts, topic);
            }

            MessageMetric metric = new MessageMetric(
                    correlationId, eventType, topic, key, status, durationMs, errorMessage, payloadSize
            );

            recentMessages.addFirst(metric);
            while (recentMessages.size() > MAX_RECENT_HISTORY) {
                recentMessages.pollLast();
            }

            latencies.add(durationMs);
            if (latencies.size() > MAX_LATENCY_SAMPLES) {
                // Keep a recent rolling window for latency statistics.
                latencies.subList(0, latencies.size() - MAX_LATENCY_SAMPLES).clear();
            }
        }
    }

    /**
     * Increments a bounded distribution, folding unseen values into an overflow
     * bucket once the limit is reached. The caller holds {@link #metricsLock},
     * so the size check and insertion are atomic with respect to reset and to
     * other recordings.
     *
     * @param counts distribution map
     * @param key observed value
     */
    private void incrementBounded(Map<String, AtomicLong> counts, String key) {
        AtomicLong counter = counts.get(key);
        if (counter == null) {
            counter = counts.size() < MAX_DISTRIBUTION_KEYS
                    ? counts.computeIfAbsent(key, ignored -> new AtomicLong(0))
                    : counts.computeIfAbsent(OVERFLOW_KEY, ignored -> new AtomicLong(0));
        }
        counter.incrementAndGet();
    }

    /**
     * Builds an aggregated metrics snapshot.
     *
     * @return current counters, rates, latency percentiles and recent activity
     */
    public DashboardMetrics getDashboardMetrics() {
        DashboardMetrics metrics = new DashboardMetrics();
        // One lock spans the totals and the detail structures so a concurrent
        // reset can never produce totals that disagree with the snapshot.
        synchronized (metricsLock) {
            long processed = totalProcessed.get();
            long succeeded = totalSucceeded.get();
            long failed = totalFailed.get();

            metrics.setTotalProcessed(processed);
            metrics.setTotalSucceeded(succeeded);
            metrics.setTotalFailed(failed);

            double successRate = processed > 0 ? succeeded * 100.0 / processed : 100.0;
            double failureRate = processed > 0 ? failed * 100.0 / processed : 0.0;
            metrics.setSuccessRatePercent(Math.round(successRate * 100.0) / 100.0);
            metrics.setFailureRatePercent(Math.round(failureRate * 100.0) / 100.0);

            long uptimeSeconds = Math.max(1, Instant.now().getEpochSecond() - startTime.getEpochSecond());
            metrics.setUptimeSeconds(uptimeSeconds);
            metrics.setThroughputPerSecond(Math.round((double) processed / uptimeSeconds * 100.0) / 100.0);

            List<Long> latencySnapshot = new ArrayList<>(latencies);
            if (!latencySnapshot.isEmpty()) {
                Collections.sort(latencySnapshot);
                long sum = latencySnapshot.stream().mapToLong(Long::longValue).sum();
                metrics.setAverageLatencyMs(Math.round((double) sum / latencySnapshot.size() * 10.0) / 10.0);
                metrics.setMinLatencyMs(latencySnapshot.get(0));
                metrics.setMaxLatencyMs(latencySnapshot.get(latencySnapshot.size() - 1));

                int p95Index = (int) Math.ceil(0.95 * latencySnapshot.size()) - 1;
                p95Index = Math.max(0, Math.min(p95Index, latencySnapshot.size() - 1));
                metrics.setP95LatencyMs(latencySnapshot.get(p95Index));
            } else {
                metrics.setAverageLatencyMs(0.0);
                metrics.setMinLatencyMs(0);
                metrics.setMaxLatencyMs(0);
                metrics.setP95LatencyMs(0.0);
            }

            Map<String, Long> eventsTypeMap = new HashMap<>();
            eventTypeCounts.forEach((key, value) -> eventsTypeMap.put(key, value.get()));
            metrics.setEventsByType(eventsTypeMap);

            Map<String, Long> eventsTopicMap = new HashMap<>();
            topicCounts.forEach((key, value) -> eventsTopicMap.put(key, value.get()));
            metrics.setEventsByTopic(eventsTopicMap);

            metrics.setRecentMessages(new ArrayList<>(recentMessages));

            Map<String, Long> statusMap = new HashMap<>();
            statusMap.put(AppStatus.SUCCESS, succeeded);
            statusMap.put(AppStatus.FAILED, failed);
            metrics.setEventsByStatus(statusMap);
        }

        return metrics;
    }

    /**
     * Resets all in-memory counters, distributions, history and latency samples.
     *
     * <p>Micrometer counters and the publish timer are cumulative and are
     * intentionally not reset; Prometheus rate calculations rely on monotonic
     * counters. The total-messages gauge follows {@code totalProcessed} and
     * therefore resets with it.</p>
     */
    public void resetMetrics() {
        synchronized (metricsLock) {
            totalProcessed.set(0);
            totalSucceeded.set(0);
            totalFailed.set(0);
            eventTypeCounts.clear();
            topicCounts.clear();
            recentMessages.clear();
            latencies.clear();
        }
        LOG.info("message_metrics_reset");
    }
}
