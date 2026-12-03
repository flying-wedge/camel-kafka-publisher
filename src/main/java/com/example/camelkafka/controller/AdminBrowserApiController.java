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
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.security.SecurityAuditLogger;
import com.example.camelkafka.service.AdminOperationsFacade;
import com.example.camelkafka.service.DeadLetterService;
import com.example.camelkafka.service.EventPublisherService;
import com.example.camelkafka.service.MessageMetricsService;
import io.swagger.v3.oas.annotations.Hidden;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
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
import java.util.Optional;

/**
 * Session-authenticated endpoints used by the server-rendered dashboard.
 *
 * <p>These endpoints are deliberately separate from the machine API: they rely
 * on the browser's session cookie and are protected by Spring Security's CSRF
 * token. JavaScript reads the token from meta tags and sends it in the
 * {@code X-CSRF-TOKEN} header, so no credentials are embedded in the page.</p>
 */
@RestController
@Hidden
@RequestMapping(ApiPaths.ADMIN_BROWSER_API)
public class AdminBrowserApiController {

    /** Response key carrying a human-readable message. */
    public static final String RESPONSE_MESSAGE = AdminOperationsFacade.RESPONSE_MESSAGE;

    /** Maximum number of fallback entries returned by the inspection endpoint. */
    public static final int DEFAULT_DLQ_LIMIT = 100;

    private static final Logger LOG = LoggerFactory.getLogger(AdminBrowserApiController.class);

    private final MessageMetricsService metricsService;
    private final ObservabilityService observabilityService;
    private final EventPublisherService publisherService;
    private final SecurityHardeningProperties hardeningProperties;
    private final DeadLetterService deadLetterService;
    private final SecurityAuditLogger audit;
    private final PublishErrorHttpMapper errorMapper;

    /**
     * Creates the browser API controller without a Spring-managed error mapper.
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
        this(metricsService, observabilityService, publisherService, hardeningProperties,
                deadLetterService, audit, null);
    }

    /**
     * Creates the browser API controller with the shared error mapper.
     *
     * @param metricsService message metrics
     * @param observabilityService runtime snapshot provider
     * @param publisherService event publisher
     * @param hardeningProperties reset switch
     * @param deadLetterService DLQ inspection and replay
     * @param audit audit logger
     * @param errorMapper shared code-to-status mapper
     */
    @Autowired
    public AdminBrowserApiController(MessageMetricsService metricsService,
                                     ObservabilityService observabilityService,
                                     EventPublisherService publisherService,
                                     SecurityHardeningProperties hardeningProperties,
                                     DeadLetterService deadLetterService,
                                     SecurityAuditLogger audit,
                                     PublishErrorHttpMapper errorMapper) {
        this.metricsService = metricsService;
        this.observabilityService = observabilityService;
        this.publisherService = publisherService;
        this.hardeningProperties = hardeningProperties;
        this.deadLetterService = deadLetterService;
        this.audit = audit;
        this.errorMapper = errorMapper == null ? new PublishErrorHttpMapper(null) : errorMapper;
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
        return errorMapper.single(response);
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
        Optional<Map<String, Object>> result =
                AdminOperationsFacade.resetMetrics(metricsService, hardeningProperties, audit, username);
        return result.map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(HttpStatus.FORBIDDEN).build());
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
        return ResponseEntity.ok(AdminOperationsFacade.listDeadLetters(
                deadLetterService, limit, DEFAULT_DLQ_LIMIT));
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
        String username = authentication == null ? "unknown" : authentication.getName();
        Map<String, Object> result = AdminOperationsFacade.replayDeadLetters(
                deadLetterService, audit, limit, DEFAULT_DLQ_LIMIT, username);
        LOG.info("dlq_replay_requested by={} result={}", username, result.get("replayed"));
        return ResponseEntity.ok(result);
    }
}
