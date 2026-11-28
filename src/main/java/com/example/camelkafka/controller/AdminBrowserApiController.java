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

package com.example.camelkafka.controller;

import com.example.camelkafka.api.ApiPaths;
import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.security.SecurityAuditLogger;
import com.example.camelkafka.service.DeadLetterService;
import com.example.camelkafka.service.EventPublisherService;
import com.example.camelkafka.service.MessageMetricsService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Session-authenticated endpoints used by the server-rendered dashboard.
 *
 * <p>These endpoints are deliberately separate from the machine API: they rely
 * on the browser's session cookie and are protected by Spring Security's CSRF
 * token. JavaScript reads the token from meta tags and sends it in the
 * {@code X-CSRF-TOKEN} header, so no credentials are embedded in the page.</p>
 */
@RestController
@RequestMapping(ApiPaths.ADMIN_BROWSER_API)
public class AdminBrowserApiController {

    /** Response key carrying a human-readable message. */
    public static final String RESPONSE_MESSAGE = "message";

    /** Maximum number of fallback entries returned by the inspection endpoint. */
    public static final int DEFAULT_DLQ_LIMIT = 100;

    private static final Logger LOG = LoggerFactory.getLogger(AdminBrowserApiController.class);

    private final MessageMetricsService metricsService;
    private final ObservabilityService observabilityService;
    private final EventPublisherService publisherService;
    private final SecurityHardeningProperties hardeningProperties;
    private final DeadLetterService deadLetterService;
    private final SecurityAuditLogger audit;

    /**
     * Creates the browser API controller.
     *
     * @param metricsService message metrics
     * @param observabilityService runtime snapshot provider
     * @param publisherService event publisher
     * @param hardeningProperties reset switch
     * @param deadLetterService DLQ inspection and replay
     * @param audit audit logger
     */
    public AdminBrowserApiController(MessageMetricsService metricsService,
                                     ObservabilityService observabilityService,
                                     EventPublisherService publisherService,
                                     SecurityHardeningProperties hardeningProperties,
                                     DeadLetterService deadLetterService,
                                     SecurityAuditLogger audit) {
        this.metricsService = metricsService;
        this.observabilityService = observabilityService;
        this.publisherService = publisherService;
        this.hardeningProperties = hardeningProperties;
        this.deadLetterService = deadLetterService;
        this.audit = audit;
    }

    /**
     * Returns the current aggregated metrics snapshot.
     *
     * @return message-processing statistics
     */
    @GetMapping(ApiPaths.BROWSER_METRICS)
    public ResponseEntity<DashboardMetrics> getMetrics() {
        return ResponseEntity.ok(metricsService.getDashboardMetrics());
    }

    /**
     * Returns the full observability snapshot.
     *
     * @return runtime telemetry
     */
    @GetMapping(ApiPaths.BROWSER_OBSERVABILITY)
    public ResponseEntity<ObservabilitySnapshot> getObservability() {
        return ResponseEntity.ok(observabilityService.snapshot());
    }

    /**
     * Publishes an event from the dashboard console.
     *
     * @param request validated publish request
     * @return publish outcome
     */
    @PostMapping(ApiPaths.BROWSER_PUBLISH)
    public ResponseEntity<PublishResponse> publish(@Valid @RequestBody PublishRequest request) {
        PublishResponse response = publisherService.publishEvent(request);
        return "SUCCESS".equals(response.getStatus())
                ? ResponseEntity.ok(response)
                : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(response);
    }

    /**
     * Resets in-memory metrics.
     *
     * @param authentication current administrator
     * @return confirmation payload
     */
    @PostMapping(ApiPaths.BROWSER_METRICS_RESET)
    public ResponseEntity<Map<String, Object>> resetMetrics(Authentication authentication) {
        String username = authentication == null ? "unknown" : authentication.getName();
        if (!hardeningProperties.isAllowMetricsReset()) {
            audit.adminAction("metrics_reset", username, correlationId(), "denied");
            return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
        }
        metricsService.resetMetrics();
        audit.adminAction("metrics_reset", username, correlationId(), "success");
        return ResponseEntity.ok(Map.of("status", "SUCCESS",
                RESPONSE_MESSAGE, "Message processing metrics have been reset"));
    }

    /**
     * Lists retained dead-letter fallback entries.
     *
     * @param limit maximum entries to return
     * @return retained entries
     */
    @GetMapping(ApiPaths.BROWSER_DLQ)
    public ResponseEntity<List<DeadLetterService.DlqEntry>> listDeadLetters(
            @RequestParam(name = "limit", defaultValue = "" + DEFAULT_DLQ_LIMIT) int limit) {
        return ResponseEntity.ok(deadLetterService.list(limit));
    }

    /**
     * Replays retained dead-letter fallback entries.
     *
     * @param limit maximum entries to replay
     * @param authentication current administrator
     * @return number of replayed entries
     */
    @PostMapping(ApiPaths.BROWSER_DLQ_REPLAY)
    public ResponseEntity<Map<String, Object>> replayDeadLetters(
            @RequestParam(name = "limit", defaultValue = "" + DEFAULT_DLQ_LIMIT) int limit,
            Authentication authentication) {
        int replayed = deadLetterService.replay(limit);
        String username = authentication == null ? "unknown" : authentication.getName();
        audit.adminAction("dlq_replay", username, correlationId(), "replayed=" + replayed);
        LOG.info("dlq_replay_requested by={} replayed={}", username, replayed);
        return ResponseEntity.ok(Map.of("status", "SUCCESS", "replayed", replayed));
    }

    private String correlationId() {
        String correlationId = MDC.get(MdcKeys.CORRELATION_ID);
        return correlationId == null ? "unknown" : correlationId;
    }
}
