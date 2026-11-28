package com.example.camelkafka.service;

import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.route.KafkaProducerRoute;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Publishes events into the Camel route and translates the outcome into API
 * responses.
 *
 * <p>Each publication receives a correlation identifier that is placed in the
 * SLF4J MDC and in the Camel exchange headers, so servlet, service and route
 * log lines can be joined. Delivery metrics are recorded by the Camel route
 * itself, after the Kafka producer has acknowledged the message.</p>
 */
@Service
public class EventPublisherService {

    /** Prefix applied to request metadata that is promoted to Camel headers. */
    public static final String META_HEADER_PREFIX = "X-Meta-";

    /** Default logical source when a request does not provide one. */
    public static final String DEFAULT_SOURCE = "camel-producer-service";

    private static final Logger LOG = LoggerFactory.getLogger(EventPublisherService.class);

    private final ProducerTemplate producerTemplate;
    private final KafkaCamelConfig kafkaCamelConfig;
    private final Pattern allowedTopicPattern;

    /**
     * Creates the publishing service.
     *
     * @param producerTemplate Camel producer used to send exchanges
     * @param kafkaCamelConfig configuration providing the default topic
     * @param publishingProperties externalized topic allowlist
     */
    public EventPublisherService(ProducerTemplate producerTemplate, KafkaCamelConfig kafkaCamelConfig,
                                 PublishingProperties publishingProperties) {
        this.producerTemplate = producerTemplate;
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.allowedTopicPattern = Pattern.compile(publishingProperties.getAllowedTopicPattern());
    }

    /**
     * Publishes a single event synchronously.
     *
     * @param request event to publish
     * @return successful or failed publish response
     */
    public PublishResponse publishEvent(PublishRequest request) {
        long startTime = System.currentTimeMillis();
        String previousCorrelationId = MDC.get(MdcKeys.CORRELATION_ID);
        String previousEventType = MDC.get(MdcKeys.EVENT_TYPE);
        String previousTopic = MDC.get(MdcKeys.TOPIC);
        String correlationId = previousCorrelationId != null && !previousCorrelationId.isBlank()
                ? previousCorrelationId
                : UUID.randomUUID().toString();
        String targetTopic = (request.getTopic() != null && !request.getTopic().isBlank())
                ? request.getTopic()
                : kafkaCamelConfig.getDefaultTopic();

        if (!allowedTopicPattern.matcher(targetTopic).matches()) {
            long duration = System.currentTimeMillis() - startTime;
            LOG.warn("event_publish_rejected reason=topic_not_allowed eventType={} topic={} correlationId={}",
                    request.getEventType(), targetTopic, correlationId);
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                    "Topic is not permitted by the configured allowlist", duration);
        }

        MDC.put(MdcKeys.CORRELATION_ID, correlationId);
        MDC.put(MdcKeys.EVENT_TYPE, request.getEventType());
        MDC.put(MdcKeys.TOPIC, targetTopic);

        try {
            EventMessage eventMessage = new EventMessage(
                    request.getEventType(),
                    request.getSource() != null ? request.getSource() : DEFAULT_SOURCE,
                    request.getPayload(),
                    request.getMetadata()
            );
            eventMessage.setCorrelationId(correlationId);

            Map<String, Object> headers = buildHeaders(request, targetTopic, correlationId);

            LOG.info("event_publish_started eventType={} topic={} partitionKey={} correlationId={} route={}",
                    request.getEventType(), targetTopic, request.getKey(), correlationId,
                    KafkaProducerRoute.DIRECT_PUBLISH_URI);

            producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, eventMessage, headers);

            long duration = System.currentTimeMillis() - startTime;
            LOG.info("event_publish_completed eventType={} topic={} correlationId={} durationMs={}",
                    request.getEventType(), targetTopic, correlationId, duration);
            return PublishResponse.success(correlationId, targetTopic, request.getEventType(), duration);

        } catch (Exception ex) {
            long duration = System.currentTimeMillis() - startTime;
            String errorMsg = ex instanceof CamelExecutionException && ex.getCause() != null
                    ? ex.getCause().getMessage()
                    : ex.getMessage();

            LOG.error("event_publish_failed eventType={} topic={} correlationId={} durationMs={} reason={}",
                    request.getEventType(), targetTopic, correlationId, duration, errorMsg, ex);
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(), errorMsg, duration);
        } finally {
            restoreMdc(MdcKeys.CORRELATION_ID, previousCorrelationId);
            restoreMdc(MdcKeys.EVENT_TYPE, previousEventType);
            restoreMdc(MdcKeys.TOPIC, previousTopic);
        }
    }

    /**
     * Publishes a batch of events sequentially.
     *
     * @param requests events to publish; may be {@code null} or empty
     * @return one response per request, in request order
     */
    public List<PublishResponse> publishBatch(List<PublishRequest> requests) {
        List<PublishResponse> responses = new ArrayList<>();
        if (requests == null || requests.isEmpty()) {
            LOG.warn("event_batch_empty");
            return responses;
        }

        LOG.info("event_batch_started requested={}", requests.size());
        for (PublishRequest request : requests) {
            responses.add(publishEvent(request));
        }
        LOG.info("event_batch_completed requested={} responses={}", requests.size(), responses.size());
        return responses;
    }

    private Map<String, Object> buildHeaders(PublishRequest request, String targetTopic, String correlationId) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, targetTopic);
        if (request.getKey() != null && !request.getKey().isBlank()) {
            headers.put(KafkaConstants.KEY, request.getKey());
        }
        headers.put(KafkaProducerRoute.HEADER_CORRELATION_ID, correlationId);
        headers.put(KafkaProducerRoute.HEADER_EVENT_TYPE, request.getEventType());

        if (request.getMetadata() != null) {
            request.getMetadata().forEach((key, value) -> headers.put(META_HEADER_PREFIX + key, value));
        }
        return headers;
    }

    private void restoreMdc(String key, String previousValue) {
        if (previousValue == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previousValue);
        }
    }
}
