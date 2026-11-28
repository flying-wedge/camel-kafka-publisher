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
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.Map;

/**
 * Request body accepted by the event publishing API.
 *
 * <p>The event type is mandatory. When the topic is omitted the configured
 * default topic is used. Optional metadata entries are promoted to
 * {@code X-Meta-*} Camel headers and are limited to safe string keys and
 * values. All identifiers are bounded so they cannot be used to inject
 * endpoint options, headers or unbounded metric cardinality.</p>
 */
@Schema(name = "PublishRequest", description = "Event to validate, enrich and publish through Camel to Kafka")
public class PublishRequest {

    /** Validation message used when the event type is missing. */
    public static final String MESSAGE_EVENT_TYPE_REQUIRED = "eventType is required";

    /** Validation message used when the payload is missing. */
    public static final String MESSAGE_PAYLOAD_REQUIRED = "payload is required";

    /** Maximum number of metadata entries accepted per event. */
    public static final int MAX_METADATA_ENTRIES = 20;

    /** Maximum event-type length. */
    public static final int MAX_EVENT_TYPE_LENGTH = 100;

    /** Maximum topic length, matching Kafka's own limit. */
    public static final int MAX_TOPIC_LENGTH = 249;

    /** Maximum partition-key length. */
    public static final int MAX_KEY_LENGTH = 256;

    /** Maximum logical source length. */
    public static final int MAX_SOURCE_LENGTH = 100;

    /** Business event type, required by bean validation. */
    @Schema(description = "Business event type", example = "ORDER_CREATED",
            requiredMode = Schema.RequiredMode.REQUIRED, maxLength = MAX_EVENT_TYPE_LENGTH)
    @NotBlank(message = MESSAGE_EVENT_TYPE_REQUIRED)
    @Size(max = MAX_EVENT_TYPE_LENGTH)
    @Pattern(regexp = "^[A-Za-z0-9._:-]+$",
            message = "eventType may contain letters, digits, dot, underscore, colon and hyphen only")
    private String eventType;

    /** Target Kafka topic; the configured default is used when omitted. */
    @Schema(description = "Target Kafka topic; omit to use the configured default topic",
            example = "events.orders", maxLength = MAX_TOPIC_LENGTH)
    @Size(max = MAX_TOPIC_LENGTH)
    @Pattern(regexp = "^[A-Za-z0-9._-]{1,249}$",
            message = "topic must contain 1-249 letters, digits, dots, underscores or hyphens")
    private String topic;

    /** Optional Kafka partition key. */
    @Schema(description = "Kafka partition key", example = "ORD-10023", maxLength = MAX_KEY_LENGTH)
    @Size(max = MAX_KEY_LENGTH)
    @Pattern(regexp = "^[A-Za-z0-9._:@/-]*$",
            message = "key may contain letters, digits, dot, underscore, colon, at, slash and hyphen only")
    private String key;

    /** Business payload, required by bean validation. */
    @Schema(description = "Business payload serialized to JSON", example = "{\"orderId\":\"ORD-10023\",\"amount\":149.99}",
            requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = MESSAGE_PAYLOAD_REQUIRED)
    private Object payload;

    /** Optional logical producer name. */
    @Schema(description = "Logical producer name", example = "checkout-service", maxLength = MAX_SOURCE_LENGTH)
    @Size(max = MAX_SOURCE_LENGTH)
    @Pattern(regexp = "^[A-Za-z0-9._:-]*$",
            message = "source may contain letters, digits, dot, underscore, colon and hyphen only")
    private String source;

    /** Optional metadata promoted to Camel headers. */
    @Schema(description = "Metadata promoted to X-Meta-* Camel headers; at most 20 string entries",
            example = "{\"region\":\"us-east-1\",\"version\":\"1.0\"}")
    @Size(max = MAX_METADATA_ENTRIES)
    private Map<
            @NotBlank @Size(max = 64) @Pattern(regexp = "^[A-Za-z0-9._-]+$") String,
            @NotNull @Size(max = 256) String> metadata;

    /**
     * Optional idempotency key used to suppress duplicate client retries.
     */
    @Schema(description = "Optional idempotency key; retries with the same key are suppressed",
            example = "order-10023-attempt-1", maxLength = 128)
    @Size(max = 128)
    @Pattern(regexp = "^[A-Za-z0-9._:-]+$",
            message = "idempotencyKey may contain letters, digits, dot, underscore, colon and hyphen only")
    private String idempotencyKey;

    /**
     * Creates an empty request for Jackson deserialization.
     */
    public PublishRequest() {
    }

    /**
     * Creates a request with the four primary publishing attributes.
     *
     * @param eventType business event type
     * @param topic target Kafka topic
     * @param key optional partition key
     * @param payload business payload
     */
    public PublishRequest(String eventType, String topic, String key, Object payload) {
        this.eventType = eventType;
        this.topic = topic;
        this.key = key;
        this.payload = payload;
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
     * Returns the target Kafka topic.
     *
     * @return topic name, or {@code null} when the default should be used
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
     * Returns the Kafka partition key.
     *
     * @return partition key, or {@code null}
     */
    public String getKey() {
        return key;
    }

    /**
     * Sets the Kafka partition key.
     *
     * @param key partition key
     */
    public void setKey(String key) {
        this.key = key;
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
     * Returns the logical producer name.
     *
     * @return source name, or {@code null}
     */
    public String getSource() {
        return source;
    }

    /**
     * Sets the logical producer name.
     *
     * @param source source name
     */
    public void setSource(String source) {
        this.source = source;
    }

    /**
     * Returns the optional metadata.
     *
     * @return metadata map, or {@code null}
     */
    public Map<String, String> getMetadata() {
        return metadata;
    }

    /**
     * Sets the optional metadata.
     *
     * @param metadata metadata map
     */
    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
    }

    /**
     * Returns the optional idempotency key.
     *
     * @return idempotency key, or {@code null}
     */
    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    /**
     * Sets the optional idempotency key.
     *
     * @param idempotencyKey idempotency key
     */
    public void setIdempotencyKey(String idempotencyKey) {
        this.idempotencyKey = idempotencyKey;
    }
}
