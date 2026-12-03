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

package com.example.camelkafka.service;

import com.example.camelkafka.api.CorrelationIds;
import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.EventMessage;
import com.example.camelkafka.model.PublishErrorCode;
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

/**
 * Publishes events into the Camel route and translates the outcome into API
 * responses.
 *
 * <p>Each publication receives a correlation identifier that is placed in the
 * SLF4J MDC and in the Camel exchange headers. Delivery is protected by a
 * circuit breaker and a bounded bulkhead, so a broker outage fails requests
 * fast instead of holding servlet threads for the delivery timeout. Batch
 * requests share a wall-clock budget. Responses contain stable error codes and
 * generic messages; exception details stay in logs keyed by the correlation
 * identifier.</p>
 */
@Service
public class EventPublisherService {

    /** Prefix applied to request metadata that is promoted to Camel headers. */
    public static final String META_HEADER_PREFIX = EventHeaders.META_HEADER_PREFIX;

    /** Default logical source when a request does not provide one. */
    public static final String DEFAULT_SOURCE = "camel-producer-service";

    /** Generic delivery failure message returned to clients. */
    public static final String MESSAGE_DELIVERY_FAILED =
            "Event delivery failed. Quote the correlationId when contacting support.";

    /** Message returned while the circuit is open. */
    public static final String MESSAGE_CIRCUIT_OPEN =
            "Publishing is temporarily unavailable after repeated delivery failures. Retry later.";

    /** Message returned when the bulkhead is saturated. */
    public static final String MESSAGE_SERVER_BUSY =
            "Publishing capacity is exhausted. Retry later.";

    /** Message returned for a timed-out batch entry. */
    public static final String MESSAGE_BATCH_TIMEOUT =
            "Batch processing budget exhausted before this event was published.";

    private static final Logger LOG = LoggerFactory.getLogger(EventPublisherService.class);

    private final ProducerTemplate producerTemplate;
    private final KafkaCamelConfig kafkaCamelConfig;
    private final PublishingProperties publishingProperties;
    private final PublishingGuard publishingGuard;
    private final PublishBulkhead bulkhead;
    private final IdempotencyStore idempotencyStore;
    private final TopicValidator topicValidator;

    /**
     * Creates the publishing service.
     *
     * @param producerTemplate Camel producer used to send exchanges
     * @param kafkaCamelConfig configuration providing the default topic
     * @param publishingProperties externalized topic allowlist and limits
     * @param publishingGuard circuit breaker
     * @param bulkhead bounded concurrency guard
     * @param idempotencyStore deduplication store
     */
    public EventPublisherService(ProducerTemplate producerTemplate, KafkaCamelConfig kafkaCamelConfig,
                                 PublishingProperties publishingProperties, PublishingGuard publishingGuard,
                                 PublishBulkhead bulkhead, IdempotencyStore idempotencyStore) {
        this.producerTemplate = producerTemplate;
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.publishingProperties = publishingProperties;
        this.publishingGuard = publishingGuard;
        this.bulkhead = bulkhead;
        this.idempotencyStore = idempotencyStore;
        this.topicValidator = new TopicValidator(publishingProperties);
    }

    /**
     * Publishes a single event synchronously.
     *
     * @param request event to publish
     * @return successful or failed publish response
     */
    public PublishResponse publishEvent(PublishRequest request) {
        long startTime = System.currentTimeMillis();
        if (request == null) {
            return PublishResponse.failure(UUID.randomUUID().toString(), null, null,
                    PublishErrorCode.INVALID_REQUEST, "Request must not be null", 0L);
        }
        String correlationId = CorrelationIds.resolve(MDC.get(MdcKeys.CORRELATION_ID));
        String targetTopic = topicValidator.resolve(request.getTopic(), kafkaCamelConfig::getDefaultTopic);

        if (!topicValidator.isValid(targetTopic)) {
            long duration = System.currentTimeMillis() - startTime;
            LOG.debug("event_publish_rejected reason=topic_not_allowed eventType={} correlationId={}",
                    request.getEventType(), correlationId);
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                    PublishErrorCode.TOPIC_NOT_ALLOWED,
                    TopicValidator.MESSAGE_TOPIC_NOT_ALLOWED, duration);
        }

        if (!bulkhead.tryAcquire()) {
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                    PublishErrorCode.SERVER_BUSY, MESSAGE_SERVER_BUSY,
                    System.currentTimeMillis() - startTime);
        }

        PublishingGuard.Permit permit = publishingGuard.tryAcquire();
        if (permit == null) {
            bulkhead.release();
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                    publishingGuard.openErrorCode(), MESSAGE_CIRCUIT_OPEN,
                    System.currentTimeMillis() - startTime);
        }

        String idempotencyKey = request.getIdempotencyKey();
        String previousCorrelationId = MDC.get(MdcKeys.CORRELATION_ID);
        String previousEventType = MDC.get(MdcKeys.EVENT_TYPE);
        String previousTopic = MDC.get(MdcKeys.TOPIC);
        boolean probeResolved = false;
        boolean claimAcquired = false;
        boolean claimCompleted = false;
        boolean delivered = false;
        boolean mdcUpdated = false;

        // Everything after permit acquisition is inside this try/finally: on any
        // exit path the permit is released and an admitted probe is resolved.
        try {
            IdempotencyStore.Claim claim = idempotencyStore.claim(idempotencyKey);
            if (claim == IdempotencyStore.Claim.DUPLICATE) {
                LOG.info("event_publish_duplicate_suppressed eventType={} correlationId={}",
                        request.getEventType(), correlationId);
                return PublishResponse.duplicate(correlationId, targetTopic, request.getEventType(),
                        System.currentTimeMillis() - startTime);
            }
            if (claim == IdempotencyStore.Claim.IN_PROGRESS) {
                return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                        PublishErrorCode.IDEMPOTENCY_IN_PROGRESS,
                        "An event with this idempotency key is already being published",
                        System.currentTimeMillis() - startTime);
            }
            claimAcquired = true;

            MDC.put(MdcKeys.CORRELATION_ID, correlationId);
            MDC.put(MdcKeys.EVENT_TYPE, request.getEventType());
            MDC.put(MdcKeys.TOPIC, targetTopic);
            mdcUpdated = true;

            EventMessage eventMessage = new EventMessage(
                    request.getEventType(),
                    request.getSource() != null ? request.getSource() : DEFAULT_SOURCE,
                    request.getPayload(),
                    request.getMetadata()
            );
            eventMessage.setCorrelationId(correlationId);

            Map<String, Object> headers = buildHeaders(request, targetTopic, correlationId);

            LOG.info("event_publish_started eventType={} topic={} correlationId={}",
                    request.getEventType(), targetTopic, correlationId);
            LOG.debug("event_publish_key eventType={} correlationId={} partitionKeyPresent={}",
                    request.getEventType(), correlationId, request.getKey() != null);

            producerTemplate.sendBodyAndHeaders(KafkaProducerRoute.DIRECT_PUBLISH_URI, eventMessage, headers);
            delivered = true;

            // Kafka has acknowledged the event. Bookkeeping must never turn a
            // successful delivery into a failure: a client retry would then
            // publish a duplicate and count a healthy delivery as a breaker
            // failure. A failed complete() leaves the claim in progress, which
            // fails closed (duplicates are worse than a temporary 409).
            try {
                idempotencyStore.complete(idempotencyKey);
                claimCompleted = true;
            } catch (RuntimeException completionFailure) {
                LOG.error("event_publish_completion_failed eventType={} topic={} correlationId={} reason={}",
                        request.getEventType(), targetTopic, correlationId,
                        completionFailure.getMessage(), completionFailure);
            }
            publishingGuard.recordSuccess(permit.isProbe());
            probeResolved = true;
            long duration = System.currentTimeMillis() - startTime;
            LOG.info("event_publish_completed eventType={} topic={} correlationId={} durationMs={}",
                    request.getEventType(), targetTopic, correlationId, duration);
            return PublishResponse.success(correlationId, targetTopic, request.getEventType(), duration);

        } catch (RuntimeException ex) {
            long duration = System.currentTimeMillis() - startTime;
            String cause = ex instanceof CamelExecutionException && ex.getCause() != null
                    ? ex.getCause().getMessage() : ex.getMessage();
            if (delivered) {
                // Defensive: any post-delivery runtime failure still means the
                // broker accepted the event.
                publishingGuard.recordSuccess(permit.isProbe());
                probeResolved = true;
                LOG.error("event_publish_post_delivery_failed eventType={} topic={} correlationId={} "
                                + "durationMs={} reason={}",
                        request.getEventType(), targetTopic, correlationId, duration, cause, ex);
                return PublishResponse.success(correlationId, targetTopic, request.getEventType(), duration);
            }
            if (claimAcquired) {
                releaseClaim(idempotencyKey);
                claimAcquired = false;
                publishingGuard.recordFailure(permit.isProbe());
                probeResolved = true;
                LOG.error("event_publish_failed eventType={} topic={} correlationId={} durationMs={} reason={}",
                        request.getEventType(), targetTopic, correlationId, duration, cause, ex);
            } else {
                LOG.error("event_publish_setup_failed eventType={} topic={} correlationId={} "
                                + "durationMs={} reason={}",
                        request.getEventType(), targetTopic, correlationId, duration, cause, ex);
            }
            return PublishResponse.failure(correlationId, targetTopic, request.getEventType(),
                    PublishErrorCode.DELIVERY_FAILED, MESSAGE_DELIVERY_FAILED, duration);
        } finally {
            if (claimAcquired && !delivered && !claimCompleted) {
                // Covers Errors (for example OOM) that bypass the catch above.
                releaseClaim(idempotencyKey);
            }
            if (mdcUpdated) {
                restoreMdc(MdcKeys.CORRELATION_ID, previousCorrelationId);
                restoreMdc(MdcKeys.EVENT_TYPE, previousEventType);
                restoreMdc(MdcKeys.TOPIC, previousTopic);
            }
            if (!probeResolved) {
                publishingGuard.releaseProbe(permit.isProbe());
            }
            bulkhead.release();
        }
    }

    private void releaseClaim(String idempotencyKey) {
        try {
            idempotencyStore.release(idempotencyKey);
        } catch (RuntimeException releaseFailure) {
            LOG.error("event_publish_claim_release_failed reason={}",
                    releaseFailure.getMessage(), releaseFailure);
        }
    }

    /**
     * Publishes a batch of events with a bounded wall-clock budget.
     *
     * <p>Events are still submitted sequentially so response order matches
     * request order, but the circuit breaker and bulkhead are shared with
     * single-event requests. Once the batch budget is exhausted the remaining
     * entries fail fast with {@link PublishErrorCode#BATCH_TIMEOUT} instead of
     * holding the request thread far beyond the ingress timeout.</p>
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

        long deadline = System.currentTimeMillis() + publishingProperties.getMaxBatchDurationMs();
        LOG.info("event_batch_started requested={} budgetMs={}",
                requests.size(), publishingProperties.getMaxBatchDurationMs());
        for (PublishRequest request : requests) {
            if (System.currentTimeMillis() > deadline) {
                responses.add(PublishResponse.failure(UUID.randomUUID().toString(),
                        request == null ? null : request.getTopic(),
                        request == null ? null : request.getEventType(),
                        PublishErrorCode.BATCH_TIMEOUT, MESSAGE_BATCH_TIMEOUT, 0L));
            } else {
                responses.add(publishEvent(request));
            }
        }
        long failures = responses.stream().filter(response -> !"SUCCESS".equals(response.getStatus())).count();
        LOG.info("event_batch_completed requested={} responses={} failures={}",
                requests.size(), responses.size(), failures);
        return responses;
    }

    private Map<String, Object> buildHeaders(PublishRequest request, String targetTopic, String correlationId) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(KafkaConstants.TOPIC, targetTopic);
        headers.put(KafkaConstants.OVERRIDE_TOPIC, targetTopic);
        if (request.getKey() != null && !request.getKey().isBlank()) {
            headers.put(KafkaConstants.KEY, request.getKey());
        }
        headers.put(EventHeaders.CORRELATION_ID, correlationId);
        headers.put(EventHeaders.EVENT_TYPE, request.getEventType());
        EventHeaders.applyMetadata(headers, request.getMetadata());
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
