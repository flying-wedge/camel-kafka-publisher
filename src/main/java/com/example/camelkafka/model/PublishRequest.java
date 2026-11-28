package com.example.camelkafka.model;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.util.Map;

/**
 * Request body accepted by the event publishing API.
 *
 * <p>The event type is mandatory. When the topic is omitted the configured
 * default topic is used. Optional metadata entries are promoted to
 * {@code X-Meta-*} Camel headers.</p>
 */
@Schema(name = "PublishRequest", description = "Event to validate, enrich and publish through Camel to Kafka")
public class PublishRequest {

    /** Validation message used when the event type is missing. */
    public static final String MESSAGE_EVENT_TYPE_REQUIRED = "eventType is required";

    /** Validation message used when the payload is missing. */
    public static final String MESSAGE_PAYLOAD_REQUIRED = "payload is required";

    /** Business event type, required by bean validation. */
    @Schema(description = "Business event type", example = "ORDER_CREATED",
            requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = MESSAGE_EVENT_TYPE_REQUIRED)
    private String eventType;

    /** Target Kafka topic; the configured default is used when blank. */
    @Schema(description = "Target Kafka topic; omit to use the configured default topic",
            example = "events.orders")
    private String topic;

    /** Optional Kafka partition key. */
    @Schema(description = "Kafka partition key", example = "ORD-10023")
    private String key;

    /** Business payload, required by bean validation. */
    @Schema(description = "Business payload serialized to JSON", example = "{\"orderId\":\"ORD-10023\",\"amount\":149.99}",
            requiredMode = Schema.RequiredMode.REQUIRED)
    @NotNull(message = MESSAGE_PAYLOAD_REQUIRED)
    private Object payload;

    /** Optional logical producer name. */
    @Schema(description = "Logical producer name", example = "checkout-service")
    private String source;

    /** Optional metadata promoted to Camel headers. */
    @Schema(description = "Metadata promoted to X-Meta-* Camel headers",
            example = "{\"region\":\"us-east-1\",\"version\":\"1.0\"}")
    private Map<String, Object> metadata;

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
    public Map<String, Object> getMetadata() {
        return metadata;
    }

    /**
     * Sets the optional metadata.
     *
     * @param metadata metadata map
     */
    public void setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
    }
}
