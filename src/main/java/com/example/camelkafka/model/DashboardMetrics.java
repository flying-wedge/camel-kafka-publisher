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

    /**
     * Creates an empty metrics snapshot.
     */
    public DashboardMetrics() {
    }

    /**
     * Returns the total number of publish attempts.
     *
     * @return total processed count
     */
    public long getTotalProcessed() {
        return totalProcessed;
    }

    /**
     * Sets the total number of publish attempts.
     *
     * @param totalProcessed total processed count
     */
    public void setTotalProcessed(long totalProcessed) {
        this.totalProcessed = totalProcessed;
    }

    /**
     * Returns the number of successful deliveries.
     *
     * @return successful delivery count
     */
    public long getTotalSucceeded() {
        return totalSucceeded;
    }

    /**
     * Sets the number of successful deliveries.
     *
     * @param totalSucceeded successful delivery count
     */
    public void setTotalSucceeded(long totalSucceeded) {
        this.totalSucceeded = totalSucceeded;
    }

    /**
     * Returns the number of failed deliveries.
     *
     * @return failed delivery count
     */
    public long getTotalFailed() {
        return totalFailed;
    }

    /**
     * Sets the number of failed deliveries.
     *
     * @param totalFailed failed delivery count
     */
    public void setTotalFailed(long totalFailed) {
        this.totalFailed = totalFailed;
    }

    /**
     * Returns the successful delivery percentage.
     *
     * @return success rate in percent
     */
    public double getSuccessRatePercent() {
        return successRatePercent;
    }

    /**
     * Sets the successful delivery percentage.
     *
     * @param successRatePercent success rate in percent
     */
    public void setSuccessRatePercent(double successRatePercent) {
        this.successRatePercent = successRatePercent;
    }

    /**
     * Returns the failed delivery percentage.
     *
     * @return failure rate in percent
     */
    public double getFailureRatePercent() {
        return failureRatePercent;
    }

    /**
     * Sets the failed delivery percentage.
     *
     * @param failureRatePercent failure rate in percent
     */
    public void setFailureRatePercent(double failureRatePercent) {
        this.failureRatePercent = failureRatePercent;
    }

    /**
     * Returns the average publishing latency.
     *
     * @return average latency in milliseconds
     */
    public double getAverageLatencyMs() {
        return averageLatencyMs;
    }

    /**
     * Sets the average publishing latency.
     *
     * @param averageLatencyMs average latency in milliseconds
     */
    public void setAverageLatencyMs(double averageLatencyMs) {
        this.averageLatencyMs = averageLatencyMs;
    }

    /**
     * Returns the minimum publishing latency.
     *
     * @return minimum latency in milliseconds
     */
    public long getMinLatencyMs() {
        return minLatencyMs;
    }

    /**
     * Sets the minimum publishing latency.
     *
     * @param minLatencyMs minimum latency in milliseconds
     */
    public void setMinLatencyMs(long minLatencyMs) {
        this.minLatencyMs = minLatencyMs;
    }

    /**
     * Returns the maximum publishing latency.
     *
     * @return maximum latency in milliseconds
     */
    public long getMaxLatencyMs() {
        return maxLatencyMs;
    }

    /**
     * Sets the maximum publishing latency.
     *
     * @param maxLatencyMs maximum latency in milliseconds
     */
    public void setMaxLatencyMs(long maxLatencyMs) {
        this.maxLatencyMs = maxLatencyMs;
    }

    /**
     * Returns the 95th percentile publishing latency.
     *
     * @return p95 latency in milliseconds
     */
    public double getP95LatencyMs() {
        return p95LatencyMs;
    }

    /**
     * Sets the 95th percentile publishing latency.
     *
     * @param p95LatencyMs p95 latency in milliseconds
     */
    public void setP95LatencyMs(double p95LatencyMs) {
        this.p95LatencyMs = p95LatencyMs;
    }

    /**
     * Returns the average processing throughput.
     *
     * @return messages per second since startup
     */
    public double getThroughputPerSecond() {
        return throughputPerSecond;
    }

    /**
     * Sets the average processing throughput.
     *
     * @param throughputPerSecond messages per second since startup
     */
    public void setThroughputPerSecond(double throughputPerSecond) {
        this.throughputPerSecond = throughputPerSecond;
    }

    /**
     * Returns message counts grouped by event type.
     *
     * @return mutable map of event type to count
     */
    public Map<String, Long> getEventsByType() {
        return eventsByType;
    }

    /**
     * Sets message counts grouped by event type.
     *
     * @param eventsByType map of event type to count
     */
    public void setEventsByType(Map<String, Long> eventsByType) {
        this.eventsByType = eventsByType;
    }

    /**
     * Returns message counts grouped by Kafka topic.
     *
     * @return mutable map of topic to count
     */
    public Map<String, Long> getEventsByTopic() {
        return eventsByTopic;
    }

    /**
     * Sets message counts grouped by Kafka topic.
     *
     * @param eventsByTopic map of topic to count
     */
    public void setEventsByTopic(Map<String, Long> eventsByTopic) {
        this.eventsByTopic = eventsByTopic;
    }

    /**
     * Returns message counts grouped by delivery status.
     *
     * @return mutable map of status to count
     */
    public Map<String, Long> getEventsByStatus() {
        return eventsByStatus;
    }

    /**
     * Sets message counts grouped by delivery status.
     *
     * @param eventsByStatus map of status to count
     */
    public void setEventsByStatus(Map<String, Long> eventsByStatus) {
        this.eventsByStatus = eventsByStatus;
    }

    /**
     * Returns the recent message history.
     *
     * @return mutable list of recent messages, newest first
     */
    public List<MessageMetric> getRecentMessages() {
        return recentMessages;
    }

    /**
     * Sets the recent message history.
     *
     * @param recentMessages list of recent messages, newest first
     */
    public void setRecentMessages(List<MessageMetric> recentMessages) {
        this.recentMessages = recentMessages;
    }

    /**
     * Returns the uptime of the metrics service.
     *
     * @return uptime in seconds
     */
    public long getUptimeSeconds() {
        return uptimeSeconds;
    }

    /**
     * Sets the uptime of the metrics service.
     *
     * @param uptimeSeconds uptime in seconds
     */
    public void setUptimeSeconds(long uptimeSeconds) {
        this.uptimeSeconds = uptimeSeconds;
    }
}
