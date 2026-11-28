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
import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Exposes runtime observability data for dashboards, operators and probes.
 *
 * <p>The full snapshot is restricted to administrators through the security
 * configuration. A minimal health projection is public so external load
 * balancers and Kubernetes probes can consume it without credentials.</p>
 */
@RestController
@RequestMapping(ApiPaths.API_V1)
@Tag(name = ApiTags.OBSERVABILITY, description = "Runtime snapshots, probes and component health")
public class ObservabilityRestController {

    /** Health response key for the overall status. */
    public static final String KEY_STATUS = "status";

    /** Health response key for the application name. */
    public static final String KEY_APPLICATION = "application";

    /** Health response key for the build version. */
    public static final String KEY_VERSION = "version";

    /** Health response key for the uptime. */
    public static final String KEY_UPTIME_SECONDS = "uptimeSeconds";

    /** Health response key for the snapshot timestamp. */
    public static final String KEY_TIMESTAMP = "timestamp";

    private static final Logger LOG = LoggerFactory.getLogger(ObservabilityRestController.class);

    private final ObservabilityService observabilityService;

    /**
     * Creates the controller.
     *
     * @param observabilityService snapshot provider
     */
    public ObservabilityRestController(ObservabilityService observabilityService) {
        this.observabilityService = observabilityService;
    }

    /**
     * Returns the complete observability snapshot.
     *
     * @return runtime, JVM, HTTP and messaging telemetry
     */
    @Operation(
            summary = "Get the full observability snapshot",
            description = "Returns JVM telemetry, HTTP request metrics, message-pipeline counters, "
                    + "Camel state, Kafka configuration and component health. Requires ROLE_ADMIN.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Current observability snapshot",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = ObservabilitySnapshot.class))),
            @ApiResponse(responseCode = "401", description = "Missing or invalid credentials"),
            @ApiResponse(responseCode = "403", description = "Authenticated user lacks ROLE_ADMIN")
    })
    @GetMapping(ApiPaths.ADMIN_OBSERVABILITY)
    public ResponseEntity<ObservabilitySnapshot> getObservability() {
        ObservabilitySnapshot snapshot = observabilityService.snapshot();
        LOG.info("observability_snapshot_served camelStatus={} messagesProcessed={} httpRequests={}",
                snapshot.getCamelStatus(), snapshot.getMessagesProcessed(), snapshot.getHttpRequestsTotal());
        return ResponseEntity.ok(snapshot);
    }

    /**
     * Returns a minimal, unauthenticated health projection.
     *
     * @return status, uptime and timestamp suitable for probes
     */
    @Operation(
            summary = "Public health projection",
            description = "Minimal unauthenticated health response for load balancers and Kubernetes probes. "
                    + "Use /actuator/health for detailed Actuator health.")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Health projection",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = Map.class)))
    })
    @GetMapping(ApiPaths.OBSERVABILITY_HEALTH)
    public ResponseEntity<Map<String, Object>> getHealth() {
        ObservabilitySnapshot snapshot = observabilityService.snapshot();
        Map<String, Object> health = new LinkedHashMap<>();
        health.put(KEY_STATUS,
                AppStatus.STARTED.equalsIgnoreCase(snapshot.getCamelStatus()) ? AppStatus.UP : AppStatus.DEGRADED);
        health.put(KEY_APPLICATION, snapshot.getApplication());
        health.put(KEY_VERSION, snapshot.getVersion());
        health.put(KEY_UPTIME_SECONDS, snapshot.getUptimeSeconds());
        health.put(KEY_TIMESTAMP, Instant.now().toString());

        LOG.debug("observability_health_served status={} uptimeSeconds={}",
                health.get(KEY_STATUS), health.get(KEY_UPTIME_SECONDS));
        return ResponseEntity.ok(health);
    }
}
