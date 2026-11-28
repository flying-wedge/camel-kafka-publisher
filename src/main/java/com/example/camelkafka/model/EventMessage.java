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

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Envelope describing an event published through the Camel Kafka route.
 *
 * <p>Each event receives a generated identifier and an ISO-8601 timestamp when
 * it is created. The correlation identifier is assigned by the publishing
 * service so it can be propagated into logs and Kafka headers.</p>
 */
@Schema(name = "EventMessage", description = "Envelope serialized to Kafka by the Camel route")
@JsonInclude(JsonInclude.Include.NON_NULL)
public class EventMessage {

    /** Default logical source when none is supplied. */
    public static final String DEFAULT_SOURCE = "camel-kafka-middleware";

    /** Unique identifier of this event instance. */
    @Schema(description = "Unique event identifier", example = "7f6d0e0e-3f2a-4b76-b25d-6d3f4e2a1c11")
    private String eventId;

    /** Correlation identifier shared with logs and Kafka headers. */
    @Schema(description = "Correlation identifier", example = "48b6c0e8-090d-45db-9a8d-2947b5ea4420")
    private String correlationId;

    /** Business event type, for example {@code ORDER_CREATED}. */
    @Schema(description = "Business event type", example = "ORDER_CREATED")
    private String eventType;

    /** Logical producer of the event. */
    @Schema(description = "Logical event source", example = "checkout-service")
    private String source;

    /** ISO-8601 creation timestamp. */
    @Schema(description = "ISO-8601 creation timestamp", example = "2026-11-27T19:00:00Z")
    private String timestamp;

    /** Business payload, serialized as JSON by Camel. */
    @Schema(description = "Business payload serialized to JSON")
    private Object payload;

    /** Optional business metadata propagated as headers. */
    @Schema(description = "Optional business metadata")
    private Map<String, String> metadata;

    /**
     * Creates an empty event with a generated identifier and timestamp.
     */
    public EventMessage() {
        this.eventId = UUID.randomUUID().toString();
        this.timestamp = Instant.now().toString();
    }

    /**
     * Creates a fully populated event.
     *
     * @param eventType business event type
     * @param source logical producer, defaulted when {@code null}
     * @param payload business payload
     * @param metadata optional business metadata
     */
    public EventMessage(String eventType, String source, Object payload, Map<String, String> metadata) {
        this();
        this.eventType = eventType;
        this.source = source != null ? source : DEFAULT_SOURCE;
        this.payload = payload;
        this.metadata = metadata;
    }

    /**
     * Returns the unique event identifier.
     *
     * @return event identifier
     */
    public String getEventId() {
        return eventId;
    }

    /**
     * Sets the unique event identifier.
     *
     * @param eventId event identifier
     */
    public void setEventId(String eventId) {
        this.eventId = eventId;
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
     * Returns the logical event source.
     *
     * @return event source
     */
    public String getSource() {
        return source;
    }

    /**
     * Sets the logical event source.
     *
     * @param source event source
     */
    public void setSource(String source) {
        this.source = source;
    }

    /**
     * Returns the ISO-8601 creation timestamp.
     *
     * @return creation timestamp
     */
    public String getTimestamp() {
        return timestamp;
    }

    /**
     * Sets the creation timestamp.
     *
     * @param timestamp ISO-8601 timestamp
     */
    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Returns the business payload.
     *
     * @return payload object
     */
    public Object getPayload() {
        return payload;
    }

    /**
     * Sets the business payload.
     *
     * @param payload payload object
     */
    public void setPayload(Object payload) {
        this.payload = payload;
    }

    /**
     * Returns the optional business metadata.
     *
     * @return metadata map, or {@code null} when absent
     */
    public Map<String, String> getMetadata() {
        return metadata;
    }

    /**
     * Sets the optional business metadata.
     *
     * @param metadata metadata map
     */
    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
    }

    /**
     * Returns a concise representation without the payload.
     *
     * @return diagnostic string containing identifiers, type, source and timestamp
     */
    @Override
    public String toString() {
        return "EventMessage{" +
                "eventId='" + eventId + '\'' +
                ", correlationId='" + correlationId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", source='" + source + '\'' +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
