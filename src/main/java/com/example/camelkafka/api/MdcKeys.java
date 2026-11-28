package com.example.camelkafka.api;

/**
 * SLF4J MDC keys propagated through HTTP, Camel and Kafka processing.
 */
public final class MdcKeys {

    /** Request/event correlation identifier. */
    public static final String CORRELATION_ID = "correlationId";

    /** Business event type. */
    public static final String EVENT_TYPE = "eventType";

    /** Kafka topic. */
    public static final String TOPIC = "topic";

    /** HTTP method. */
    public static final String HTTP_METHOD = "httpMethod";

    /** HTTP request path. */
    public static final String HTTP_PATH = "httpPath";

    /**
     * Prevents instantiation of this constants holder.
     */
    private MdcKeys() {
        // Constants only.
    }
}
