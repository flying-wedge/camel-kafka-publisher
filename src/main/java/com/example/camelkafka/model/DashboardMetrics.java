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

package com.example.camelkafka.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;
import java.util.Map;

/**
 * Aggregated view of message-processing statistics exposed by the admin API
 * and rendered by the dashboard.
 *
 * <p>Instances are created per request, so they are effectively immutable after
 * {@link com.example.camelkafka.service.MessageMetricsService} has populated
 * them.</p>
 */
@Schema(name = "DashboardMetrics", description = "Aggregated message-processing statistics")
public class DashboardMetrics {

    /** Total number of publish attempts observed. */
    @Schema(description = "Total publish attempts", example = "42")
    private long totalProcessed;

    /** Number of attempts that reached Kafka successfully. */
    @Schema(description = "Successful deliveries", example = "40")
    private long totalSucceeded;

    /** Number of attempts that failed. */
    @Schema(description = "Failed deliveries", example = "2")
    private long totalFailed;

    /** Successful deliveries as a percentage of all attempts. */
    @Schema(description = "Success rate in percent", example = "95.24")
    private double successRatePercent;

    /** Failed deliveries as a percentage of all attempts. */
    @Schema(description = "Failure rate in percent", example = "4.76")
    private double failureRatePercent;

    /** Arithmetic mean publishing latency in milliseconds. */
    @Schema(description = "Average publishing latency in milliseconds", example = "12.5")
    private double averageLatencyMs;

    /** Smallest observed publishing latency in milliseconds. */
    @Schema(description = "Minimum publishing latency in milliseconds", example = "3")
    private long minLatencyMs;

    /** Largest observed publishing latency in milliseconds. */
    @Schema(description = "Maximum publishing latency in milliseconds", example = "40")
    private long maxLatencyMs;

    /** 95th percentile publishing latency in milliseconds. */
    @Schema(description = "95th percentile publishing latency in milliseconds", example = "35.0")
    private double p95LatencyMs;

    /** Average number of messages processed per second since startup. */
    @Schema(description = "Average processed messages per second since startup", example = "0.42")
    private double throughputPerSecond;

    /** Message counts grouped by event type. */
    @Schema(description = "Message counts grouped by event type",
            example = "{\"ORDER_CREATED\": 30, \"PAYMENT_DONE\": 12}")
    private Map<String, Long> eventsByType;

    /** Message counts grouped by Kafka topic. */
    @Schema(description = "Message counts grouped by Kafka topic",
            example = "{\"events.orders\": 30, \"events.payments\": 12}")
    private Map<String, Long> eventsByTopic;

    /** Message counts grouped by delivery status. */
    @Schema(description = "Message counts grouped by delivery status",
            example = "{\"SUCCESS\": 40, \"FAILED\": 2}")
    private Map<String, Long> eventsByStatus;

    /** Most recent message metrics, newest first. */
    @Schema(description = "Most recent message metrics, newest first")
    private List<MessageMetric> recentMessages;

    /** Seconds elapsed since the metrics service was created. */
    @Schema(description = "Uptime of the metrics service in seconds", example = "3600")
    private long uptimeSeconds;

    /** Creates an empty metrics snapshot. */
    public DashboardMetrics() {
    }

    /** Total publish attempts.
     * @return value */
    public long getTotalProcessed() {
        return totalProcessed;
    }

    /** Total publish attempts.
     * @param totalProcessed value */
    public void setTotalProcessed(long totalProcessed) {
        this.totalProcessed = totalProcessed;
    }

    /** Successful deliveries.
     * @return value */
    public long getTotalSucceeded() {
        return totalSucceeded;
    }

    /** Successful deliveries.
     * @param totalSucceeded value */
    public void setTotalSucceeded(long totalSucceeded) {
        this.totalSucceeded = totalSucceeded;
    }

    /** Failed deliveries.
     * @return value */
    public long getTotalFailed() {
        return totalFailed;
    }

    /** Failed deliveries.
     * @param totalFailed value */
    public void setTotalFailed(long totalFailed) {
        this.totalFailed = totalFailed;
    }

    /** Success rate in percent.
     * @return value */
    public double getSuccessRatePercent() {
        return successRatePercent;
    }

    /** Success rate in percent.
     * @param successRatePercent value */
    public void setSuccessRatePercent(double successRatePercent) {
        this.successRatePercent = successRatePercent;
    }

    /** Failure rate in percent.
     * @return value */
    public double getFailureRatePercent() {
        return failureRatePercent;
    }

    /** Failure rate in percent.
     * @param failureRatePercent value */
    public void setFailureRatePercent(double failureRatePercent) {
        this.failureRatePercent = failureRatePercent;
    }

    /** Average latency in milliseconds.
     * @return value */
    public double getAverageLatencyMs() {
        return averageLatencyMs;
    }

    /** Average latency in milliseconds.
     * @param averageLatencyMs value */
    public void setAverageLatencyMs(double averageLatencyMs) {
        this.averageLatencyMs = averageLatencyMs;
    }

    /** Minimum latency in milliseconds.
     * @return value */
    public long getMinLatencyMs() {
        return minLatencyMs;
    }

    /** Minimum latency in milliseconds.
     * @param minLatencyMs value */
    public void setMinLatencyMs(long minLatencyMs) {
        this.minLatencyMs = minLatencyMs;
    }

    /** Maximum latency in milliseconds.
     * @return value */
    public long getMaxLatencyMs() {
        return maxLatencyMs;
    }

    /** Maximum latency in milliseconds.
     * @param maxLatencyMs value */
    public void setMaxLatencyMs(long maxLatencyMs) {
        this.maxLatencyMs = maxLatencyMs;
    }

    /** 95th percentile latency in milliseconds.
     * @return value */
    public double getP95LatencyMs() {
        return p95LatencyMs;
    }

    /** 95th percentile latency in milliseconds.
     * @param p95LatencyMs value */
    public void setP95LatencyMs(double p95LatencyMs) {
        this.p95LatencyMs = p95LatencyMs;
    }

    /** Messages processed per second since startup.
     * @return value */
    public double getThroughputPerSecond() {
        return throughputPerSecond;
    }

    /** Messages processed per second since startup.
     * @param throughputPerSecond value */
    public void setThroughputPerSecond(double throughputPerSecond) {
        this.throughputPerSecond = throughputPerSecond;
    }

    /** Mutable map of event type to count.
     * @return value */
    public Map<String, Long> getEventsByType() {
        return eventsByType;
    }

    /** Map of event type to count.
     * @param eventsByType value */
    public void setEventsByType(Map<String, Long> eventsByType) {
        this.eventsByType = eventsByType;
    }

    /** Mutable map of topic to count.
     * @return value */
    public Map<String, Long> getEventsByTopic() {
        return eventsByTopic;
    }

    /** Map of topic to count.
     * @param eventsByTopic value */
    public void setEventsByTopic(Map<String, Long> eventsByTopic) {
        this.eventsByTopic = eventsByTopic;
    }

    /** Mutable map of status to count.
     * @return value */
    public Map<String, Long> getEventsByStatus() {
        return eventsByStatus;
    }

    /** Map of status to count.
     * @param eventsByStatus value */
    public void setEventsByStatus(Map<String, Long> eventsByStatus) {
        this.eventsByStatus = eventsByStatus;
    }

    /** Mutable list of recent messages, newest first.
     * @return value */
    public List<MessageMetric> getRecentMessages() {
        return recentMessages;
    }

    /** List of recent messages, newest first.
     * @param recentMessages value */
    public void setRecentMessages(List<MessageMetric> recentMessages) {
        this.recentMessages = recentMessages;
    }

    /** Uptime in seconds.
     * @return value */
    public long getUptimeSeconds() {
        return uptimeSeconds;
    }

    /** Uptime in seconds.
     * @param uptimeSeconds value */
    public void setUptimeSeconds(long uptimeSeconds) {
        this.uptimeSeconds = uptimeSeconds;
    }
}
