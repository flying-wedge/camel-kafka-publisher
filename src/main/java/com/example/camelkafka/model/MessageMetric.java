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

import java.time.Instant;

/**
 * Immutable-by-convention record of one message processing attempt.
 *
 * <p>The dashboard displays these entries as a live activity log. Instances
 * are stored newest first and capped by
 * {@link com.example.camelkafka.service.MessageMetricsService}.</p>
 */
@Schema(name = "MessageMetric", description = "One message processing attempt in the recent-activity log")
public class MessageMetric {

    /** Correlation identifier captured from the exchange. */
    @Schema(description = "Correlation identifier", example = "48b6c0e8-090d-45db-9a8d-2947b5ea4420")
    private String correlationId;

    /** Business event type captured from the exchange. */
    @Schema(description = "Business event type", example = "ORDER_CREATED")
    private String eventType;

    /** Kafka topic targeted by the exchange. */
    @Schema(description = "Kafka topic", example = "events.orders")
    private String topic;

    /** Kafka partition key, when one was supplied. */
    @Schema(description = "Kafka partition key", example = "ORD-10023")
    private String partitionKey;

    /** Delivery status, either {@code SUCCESS} or {@code FAILED}. */
    @Schema(description = "Delivery status", example = "SUCCESS", allowableValues = {"SUCCESS", "FAILED"})
    private String status;

    /** End-to-end processing duration in milliseconds. */
    @Schema(description = "Processing duration in milliseconds", example = "4")
    private long durationMs;

    /** ISO-8601 timestamp of the processing attempt. */
    @Schema(description = "ISO-8601 processing timestamp", example = "2026-11-27T19:00:00Z")
    private String timestamp;

    /** Failure reason for unsuccessful attempts. */
    @Schema(description = "Failure reason for unsuccessful attempts")
    private String errorMessage;

    /** Approximate payload size in characters. */
    @Schema(description = "Approximate payload size in characters", example = "120")
    private int payloadSize;

    /**
     * Creates an empty metric with the current timestamp.
     */
    public MessageMetric() {
        this.timestamp = Instant.now().toString();
    }

    /**
     * Creates a fully populated metric.
     *
     * @param correlationId correlation identifier
     * @param eventType business event type
     * @param topic Kafka topic
     * @param partitionKey Kafka partition key
     * @param status delivery status
     * @param durationMs processing duration in milliseconds
     * @param errorMessage failure reason, or {@code null}
     * @param payloadSize payload size in characters
     */
    public MessageMetric(String correlationId, String eventType, String topic, String partitionKey,
                         String status, long durationMs, String errorMessage, int payloadSize) {
        this.correlationId = correlationId;
        this.eventType = eventType;
        this.topic = topic;
        this.partitionKey = partitionKey;
        this.status = status;
        this.durationMs = durationMs;
        this.timestamp = Instant.now().toString();
        this.errorMessage = errorMessage;
        this.payloadSize = payloadSize;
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
     * Sets the correlation identifier.
     *
     * @param correlationId correlation identifier
     */
    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    /**
     * Returns the business event type.
     *
     * @return event type
     */
    public String getEventType() {
        return eventType;
    }

    /**
     * Sets the business event type.
     *
     * @param eventType event type
     */
    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    /**
     * Returns the Kafka topic.
     *
     * @return topic name
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Sets the Kafka topic.
     *
     * @param topic topic name
     */
    public void setTopic(String topic) {
        this.topic = topic;
    }

    /**
     * Returns the Kafka partition key.
     *
     * @return partition key, or {@code null}
     */
    public String getPartitionKey() {
        return partitionKey;
    }

    /**
     * Sets the Kafka partition key.
     *
     * @param partitionKey partition key
     */
    public void setPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
    }

    /**
     * Returns the delivery status.
     *
     * @return {@code SUCCESS} or {@code FAILED}
     */
    public String getStatus() {
        return status;
    }

    /**
     * Sets the delivery status.
     *
     * @param status {@code SUCCESS} or {@code FAILED}
     */
    public void setStatus(String status) {
        this.status = status;
    }

    /**
     * Returns the processing duration.
     *
     * @return duration in milliseconds
     */
    public long getDurationMs() {
        return durationMs;
    }

    /**
     * Sets the processing duration.
     *
     * @param durationMs duration in milliseconds
     */
    public void setDurationMs(long durationMs) {
        this.durationMs = durationMs;
    }

    /**
     * Returns the processing timestamp.
     *
     * @return ISO-8601 timestamp
     */
    public String getTimestamp() {
        return timestamp;
    }

    /**
     * Sets the processing timestamp.
     *
     * @param timestamp ISO-8601 timestamp
     */
    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Returns the failure reason.
     *
     * @return error message, or {@code null} for successful attempts
     */
    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Sets the failure reason.
     *
     * @param errorMessage error message
     */
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    /**
     * Returns the payload size.
     *
     * @return payload size in characters
     */
    public int getPayloadSize() {
        return payloadSize;
    }

    /**
     * Sets the payload size.
     *
     * @param payloadSize payload size in characters
     */
    public void setPayloadSize(int payloadSize) {
        this.payloadSize = payloadSize;
    }
}
