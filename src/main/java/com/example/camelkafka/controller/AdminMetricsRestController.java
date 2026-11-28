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
import com.example.camelkafka.api.ApiSecurity;
import com.example.camelkafka.api.ApiTags;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.security.SecurityAuditLogger;
import com.example.camelkafka.service.AdminOperationsFacade;
import com.example.camelkafka.service.MessageMetricsService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Administrative REST API for aggregated message metrics.
 *
 * <p>Both endpoints are protected by the {@code ROLE_ADMIN} rule configured in
 * {@link com.example.camelkafka.config.SecurityConfig}.</p>
 */
@RestController
@RequestMapping(ApiPaths.ADMIN)
@Tag(name = ApiTags.ADMIN_METRICS, description = "Aggregated message-processing metrics")
public class AdminMetricsRestController {

    /** Response key carrying the operation status. */
    public static final String RESPONSE_STATUS = AdminOperationsFacade.RESPONSE_STATUS;

    /** Response key carrying the human-readable message. */
    public static final String RESPONSE_MESSAGE = AdminOperationsFacade.RESPONSE_MESSAGE;

    /** Confirmation message returned after a reset. */
    public static final String MESSAGE_METRICS_RESET = AdminOperationsFacade.MESSAGE_METRICS_RESET;

    private static final Logger LOG = LoggerFactory.getLogger(AdminMetricsRestController.class);

    private final MessageMetricsService metricsService;
    private final SecurityHardeningProperties hardeningProperties;
    private SecurityAuditLogger audit;

    /**
     * Creates the controller.
     *
     * @param metricsService source of message-processing metrics
     * @param hardeningProperties request-protection settings
     */
    public AdminMetricsRestController(MessageMetricsService metricsService,
                                      SecurityHardeningProperties hardeningProperties) {
        this.metricsService = metricsService;
        this.hardeningProperties = hardeningProperties;
    }

    /**
     * Supplies the audit logger used by the shared facade.
     *
     * @param audit security audit logger
     */
    @Autowired(required = false)
    public void setAudit(SecurityAuditLogger audit) {
        this.audit = audit;
    }

    /**
     * Returns the current aggregated metrics snapshot.
     *
     * @return message-processing statistics
     */
    @Operation(
            summary = "Get message-processing metrics",
            description = "Returns totals, success/failure rates, latency percentiles, throughput, "
                    + "event/topic distributions and recent message history.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Current metrics snapshot",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = DashboardMetrics.class))),
            @ApiResponse(responseCode = "401", description = "Missing or invalid credentials"),
            @ApiResponse(responseCode = "403", description = "Authenticated user lacks ROLE_ADMIN")
    })
    @GetMapping(ApiPaths.ADMIN_METRICS)
    public ResponseEntity<DashboardMetrics> getMetrics() {
        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        LOG.debug("admin_metrics_served processed={} succeeded={} failed={}",
                metrics.getTotalProcessed(), metrics.getTotalSucceeded(), metrics.getTotalFailed());
        return ResponseEntity.ok(metrics);
    }

    /**
     * Resets all in-memory message counters and history.
     *
     * @return confirmation payload
     */
    @Operation(
            summary = "Reset in-memory metrics",
            description = "Clears counters, distributions, latency samples and recent history. "
                    + "Micrometer/Prometheus counters remain monotonic.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Metrics reset"),
            @ApiResponse(responseCode = "401", description = "Missing or invalid credentials"),
            @ApiResponse(responseCode = "403", description = "Authenticated user lacks ROLE_ADMIN")
    })
    @PostMapping(ApiPaths.ADMIN_METRICS_RESET)
    public ResponseEntity<Map<String, Object>> resetMetrics() {
        return AdminOperationsFacade.resetMetrics(metricsService, hardeningProperties, audit, username())
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(HttpStatus.FORBIDDEN).build());
    }

    private String username() {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        return authentication == null ? "unknown" : authentication.getName();
    }
}
