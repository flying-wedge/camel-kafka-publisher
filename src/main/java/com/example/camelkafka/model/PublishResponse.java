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

import com.example.camelkafka.api.AppStatus;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

/**
 * Result returned by the event publishing API.
 *
 * <p>Use the {@link #success} and {@link #failure} factory methods to keep the
 * response contract consistent across synchronous and batch publishing.</p>
 */
@Schema(name = "PublishResponse", description = "Outcome of one Kafka publication attempt")
@JsonInclude(JsonInclude.Include.NON_NULL)
public class PublishResponse {

    /** Message returned for a successful publication. */
    public static final String MESSAGE_SUCCESS =
            "Event published successfully to Kafka via Camel middleware";

    /** Correlation identifier assigned to the publish attempt. */
    @Schema(description = "Correlation identifier propagated to logs and Kafka headers",
            example = "48b6c0e8-090d-45db-9a8d-2947b5ea4420")
    private String correlationId;

    /** Outcome, either {@code SUCCESS} or {@code FAILED}. */
    @Schema(description = "Delivery outcome", example = "SUCCESS", allowableValues = {"SUCCESS", "FAILED"})
    private String status;

    /** Human-readable outcome description. */
    @Schema(description = "Human-readable outcome description",
            example = "Event published successfully to Kafka via Camel middleware")
    private String message;

    /** Target Kafka topic. */
    @Schema(description = "Target Kafka topic", example = "events.orders")
    private String topic;

    /** Business event type. */
    @Schema(description = "Business event type", example = "ORDER_CREATED")
    private String eventType;

    /** Epoch-millisecond response timestamp. */
    @Schema(description = "Epoch-millisecond response timestamp", example = "1795829100000")
    private Long timestamp;

    /** Processing duration in milliseconds. */
    @Schema(description = "End-to-end processing duration in milliseconds", example = "4")
    private Long durationMs;

    /** Stable machine-readable error code for failed publications. */
    @Schema(description = "Stable error code for failed publications", example = "delivery_failed")
    private String errorCode;

    /** Whether the event was suppressed as a duplicate idempotency key. */
    @Schema(description = "Whether the event was suppressed as a duplicate")
    private Boolean duplicate;

    /**
     * Creates an empty response for Jackson deserialization.
     */
    public PublishResponse() {
    }

    /**
     * Creates a successful response.
     *
     * @param correlationId correlation identifier
     * @param topic target Kafka topic
     * @param eventType business event type
     * @param durationMs processing duration in milliseconds
     * @return populated success response
     */
    public static PublishResponse success(String correlationId, String topic, String eventType, Long durationMs) {
        PublishResponse response = new PublishResponse();
        response.setCorrelationId(correlationId);
        response.setStatus(AppStatus.SUCCESS);
        response.setMessage(MESSAGE_SUCCESS);
        response.setTopic(topic);
        response.setEventType(eventType);
        response.setTimestamp(System.currentTimeMillis());
        response.setDurationMs(durationMs);
        return response;
    }

    /**
     * Creates a failed response.
     *
     * @param correlationId correlation identifier
     * @param topic target Kafka topic
     * @param eventType business event type
     * @param errorReason failure description
     * @param durationMs processing duration in milliseconds
     * @return populated failure response
     */
    public static PublishResponse failure(String correlationId, String topic, String eventType,
                                          String errorReason, Long durationMs) {
        return failure(correlationId, topic, eventType, PublishErrorCode.DELIVERY_FAILED, errorReason, durationMs);
    }

    /**
     * Creates a failed response with a stable error code.
     *
     * @param correlationId correlation identifier
     * @param topic target Kafka topic
     * @param eventType business event type
     * @param errorCode stable machine-readable error code
     * @param errorReason generic failure description
     * @param durationMs processing duration in milliseconds
     * @return populated failure response
     */
    public static PublishResponse failure(String correlationId, String topic, String eventType,
                                          PublishErrorCode errorCode, String errorReason, Long durationMs) {
        PublishResponse response = new PublishResponse();
        response.setCorrelationId(correlationId);
        response.setStatus(AppStatus.FAILED);
        response.setMessage(errorReason);
        response.setTopic(topic);
        response.setEventType(eventType);
        response.setTimestamp(System.currentTimeMillis());
        response.setDurationMs(durationMs);
        response.setErrorCode(errorCode.getCode());
        response.setDuplicate(Boolean.FALSE);
        return response;
    }

    /**
     * Creates a success response for a duplicate suppressed by an idempotency
     * key.
     *
     * @param correlationId correlation identifier of the retry
     * @param topic target Kafka topic
     * @param eventType business event type
     * @param durationMs processing duration in milliseconds
     * @return success response marked as a duplicate
     */
    public static PublishResponse duplicate(String correlationId, String topic, String eventType, Long durationMs) {
        PublishResponse response = success(correlationId, topic, eventType, durationMs);
        response.setMessage("Duplicate event suppressed by idempotency key");
        response.setDuplicate(Boolean.TRUE);
        return response;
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
     * Returns the outcome status.
     *
     * @return {@code SUCCESS} or {@code FAILED}
     */
    public String getStatus() {
        return status;
    }

    /**
     * Sets the outcome status.
     *
     * @param status outcome status
     */
    public void setStatus(String status) {
        this.status = status;
    }

    /**
     * Returns the human-readable outcome description.
     *
     * @return response message
     */
    public String getMessage() {
        return message;
    }

    /**
     * Sets the human-readable outcome description.
     *
     * @param message response message
     */
    public void setMessage(String message) {
        this.message = message;
    }

    /**
     * Returns the target Kafka topic.
     *
     * @return topic name
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Sets the target Kafka topic.
     *
     * @param topic topic name
     */
    public void setTopic(String topic) {
        this.topic = topic;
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
     * Returns the epoch-millisecond response timestamp.
     *
     * @return response timestamp
     */
    public Long getTimestamp() {
        return timestamp;
    }

    /**
     * Sets the response timestamp.
     *
     * @param timestamp epoch-millisecond timestamp
     */
    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Returns the processing duration.
     *
     * @return duration in milliseconds
     */
    public Long getDurationMs() {
        return durationMs;
    }

    /**
     * Sets the processing duration.
     *
     * @param durationMs duration in milliseconds
     */
    public void setDurationMs(Long durationMs) {
        this.durationMs = durationMs;
    }

    /**
     * Returns the stable error code.
     *
     * @return error code, or {@code null} on success
     */
    public String getErrorCode() {
        return errorCode;
    }

    /**
     * Sets the stable error code.
     *
     * @param errorCode error code
     */
    public void setErrorCode(String errorCode) {
        this.errorCode = errorCode;
    }

    /**
     * Returns whether the event was suppressed as a duplicate.
     *
     * @return {@code true} for duplicate suppression
     */
    public Boolean getDuplicate() {
        return duplicate;
    }

    /**
     * Sets the duplicate flag.
     *
     * @param duplicate whether the event was suppressed
     */
    public void setDuplicate(Boolean duplicate) {
        this.duplicate = duplicate;
    }
}
