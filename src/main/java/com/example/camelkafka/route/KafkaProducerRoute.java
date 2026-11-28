package com.example.camelkafka.route;

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.service.MessageMetricsService;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Defines the event-publishing route, its metrics interceptors and the
 * dead-letter route.
 *
 * <p>The ingress route enriches missing correlation identifiers and topics,
 * serializes non-string payloads to JSON, publishes dynamically to the topic
 * selected by the {@code kafka.TOPIC} header, and records success or failure
 * metrics. Failures are recorded once and then routed to
 * {@code direct:kafka-dlq} before the original exception is rethrown to the
 * caller.</p>
 */
@Component
public class KafkaProducerRoute extends RouteBuilder {

    /** Endpoint invoked by the publishing service to deliver an event. */
    public static final String DIRECT_PUBLISH_URI = "direct:publish-to-kafka";

    /** Endpoint that receives exchanges after a publication failure. */
    public static final String DIRECT_DLQ_URI = "direct:kafka-dlq";

    /** Route ID of the main publishing route. */
    public static final String ROUTE_ID_PUBLISH = "kafka-event-publisher-route";

    /** Route ID of the dead-letter route. */
    public static final String ROUTE_ID_DLQ = "kafka-dead-letter-queue-route";

    /** ID of the dynamic Kafka producer endpoint. */
    public static final String ENDPOINT_ID_KAFKA_PRODUCER = "kafka-producer-endpoint";

    /** Header carrying the correlation identifier. */
    public static final String HEADER_CORRELATION_ID = "X-Correlation-ID";

    /** Header carrying the business event type. */
    public static final String HEADER_EVENT_TYPE = "X-Event-Type";

    /** Header carrying the payload size in UTF-8 bytes. */
    public static final String HEADER_PAYLOAD_SIZE = "X-Payload-Size";

    /** Exchange property storing the publication start time. */
    public static final String PROPERTY_START_TIME = "PublishStartTime";

    /** Header carrying the original topic on a failure. */
    public static final String HEADER_ORIGINAL_TOPIC = "X-Original-Topic";

    /** Header carrying the failure reason on a DLQ exchange. */
    public static final String HEADER_FAILURE_REASON = "X-Failure-Reason";

    /** Header carrying the failure timestamp on a DLQ exchange. */
    public static final String HEADER_FAILURE_TIMESTAMP = "X-Failure-Timestamp";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaProducerRoute.class);

    private final KafkaCamelConfig kafkaCamelConfig;
    private final MessageMetricsService metricsService;
    private final PublishingProperties publishingProperties;

    /**
     * Creates the route definitions.
     *
     * @param kafkaCamelConfig configuration providing the default topic
     * @param metricsService metrics sink for delivery outcomes
     * @param publishingProperties externalized retry settings
     */
    public KafkaProducerRoute(KafkaCamelConfig kafkaCamelConfig, MessageMetricsService metricsService,
                              PublishingProperties publishingProperties) {
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.metricsService = metricsService;
        this.publishingProperties = publishingProperties;
    }

    /**
     * Builds the ingress, failure-handling and dead-letter routes.
     */
    @Override
    public void configure() {

        // Global exception handler for publishing failures.
        onException(Exception.class)
                .maximumRedeliveries(publishingProperties.getMaxRedeliveries())
                .redeliveryDelay(publishingProperties.getRedeliveryDelayMs())
                .backOffMultiplier(publishingProperties.getRedeliveryBackoffMultiplier())
                .handled(false) // Let the caller receive the exception after recording.
                .process(exchange -> {
                    long startTime = exchange.getProperty(PROPERTY_START_TIME, System.currentTimeMillis(), Long.class);
                    long duration = System.currentTimeMillis() - startTime;
                    String correlationId = exchange.getIn().getHeader(HEADER_CORRELATION_ID, String.class);
                    String eventType = exchange.getIn().getHeader(HEADER_EVENT_TYPE, String.class);
                    String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
                    String key = exchange.getIn().getHeader(KafkaConstants.KEY, String.class);
                    int payloadSize = exchange.getIn().getHeader(HEADER_PAYLOAD_SIZE, 0, Integer.class);

                    Exception cause = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
                    String errorMsg = cause != null ? cause.getMessage() : "Unknown Kafka publication error";

                    metricsService.recordFailure(correlationId, eventType, topic, key, duration, errorMsg, payloadSize);
                    exchange.getIn().setHeader(HEADER_ORIGINAL_TOPIC, topic);
                    exchange.getIn().setHeader(HEADER_FAILURE_REASON, errorMsg);
                    exchange.getIn().setHeader(HEADER_FAILURE_TIMESTAMP, System.currentTimeMillis());
                    LOG.error("kafka_publish_failed eventType={} topic={} correlationId={} durationMs={} reason={}",
                            eventType, topic, correlationId, duration, errorMsg);
                })
                .log(LoggingLevel.ERROR, "Failed to publish event to Kafka: ${exception.message}")
                .to(DIRECT_DLQ_URI);

        // Dead-letter route: the target endpoint is externalized for durable storage in production.
        // A route-scoped handler prevents a failing DLQ endpoint from re-entering this route
        // through the global handler, which would otherwise loop on the same failure.
        from(DIRECT_DLQ_URI)
                .routeId(ROUTE_ID_DLQ)
                .onException(Exception.class)
                    .handled(true)
                    .log(LoggingLevel.ERROR, "dlq_delivery_failed correlationId=${header.X-Correlation-ID} reason=${exception.message}")
                .end()
                .log(LoggingLevel.WARN, "Routing failed message [${header.X-Correlation-ID}] to DLQ storage")
                .to(kafkaCamelConfig.getDeadLetterEndpoint());

        // Main ingress route.
        from(DIRECT_PUBLISH_URI)
                .routeId(ROUTE_ID_PUBLISH)
                .process(exchange -> exchange.setProperty(PROPERTY_START_TIME, System.currentTimeMillis()))
                .process(exchange -> {
                    // Normalize headers.
                    String correlationId = exchange.getIn().getHeader(HEADER_CORRELATION_ID, String.class);
                    if (correlationId == null || correlationId.isBlank()) {
                        correlationId = UUID.randomUUID().toString();
                        exchange.getIn().setHeader(HEADER_CORRELATION_ID, correlationId);
                    }

                    String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
                    if (topic == null || topic.isBlank()) {
                        topic = kafkaCamelConfig.getDefaultTopic();
                        exchange.getIn().setHeader(KafkaConstants.TOPIC, topic);
                    }
                })
                .log(LoggingLevel.INFO, "Publishing event [Type: ${header.X-Event-Type}, CID: ${header.X-Correlation-ID}] to Kafka topic: ${header.kafka.TOPIC}")
                // Marshal to JSON if not already a String or byte[].
                .choice()
                    .when(exchange -> !(exchange.getIn().getBody() instanceof String
                            || exchange.getIn().getBody() instanceof byte[]))
                        .marshal().json()
                .end()
                // Measure the serialized payload, so the header reflects what Kafka receives.
                .process(exchange -> {
                    Object body = exchange.getIn().getBody();
                    byte[] serialized;
                    if (body instanceof byte[] bytes) {
                        serialized = bytes;
                    } else if (body instanceof String text) {
                        serialized = text.getBytes(StandardCharsets.UTF_8);
                    } else {
                        serialized = exchange.getIn().getBody(byte[].class);
                    }
                    exchange.getIn().setHeader(HEADER_PAYLOAD_SIZE,
                            serialized == null ? 0 : serialized.length);
                })
                // Route dynamically to a Kafka endpoint using the configured brokers.
                .toD("kafka:${header.kafka.TOPIC}?brokers={{camel.component.kafka.brokers}}")
                .id(ENDPOINT_ID_KAFKA_PRODUCER)
                .process(exchange -> {
                    Long start = exchange.getProperty(PROPERTY_START_TIME, Long.class);
                    long startTime = start != null ? start : System.currentTimeMillis();
                    long duration = System.currentTimeMillis() - startTime;
                    String correlationId = exchange.getIn().getHeader(HEADER_CORRELATION_ID, String.class);
                    String eventType = exchange.getIn().getHeader(HEADER_EVENT_TYPE, String.class);
                    String topic = exchange.getIn().getHeader(KafkaConstants.TOPIC, String.class);
                    String key = exchange.getIn().getHeader(KafkaConstants.KEY, String.class);
                    int payloadSize = exchange.getIn().getHeader(HEADER_PAYLOAD_SIZE, 0, Integer.class);

                    metricsService.recordSuccess(correlationId, eventType, topic, key, duration, payloadSize);
                })
                .log(LoggingLevel.INFO, "Successfully published event [CID: ${header.X-Correlation-ID}] to Kafka topic ${header.kafka.TOPIC}");
    }
}
