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
import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.security.SecurityAuditLogger;
import com.example.camelkafka.service.DeadLetterService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Machine API for inspecting and replaying the durable DLQ fallback store.
 */
@RestController
@RequestMapping(ApiPaths.ADMIN + ApiPaths.BROWSER_DLQ)
@Tag(name = ApiTags.ADMIN_METRICS, description = "Dead-letter inspection and replay")
public class AdminDlqRestController {

    /** Maximum entries returned when no limit is supplied. */
    public static final int DEFAULT_LIMIT = 100;

    private static final Logger LOG = LoggerFactory.getLogger(AdminDlqRestController.class);

    private final DeadLetterService deadLetterService;
    private final SecurityAuditLogger audit;

    /**
     * Creates the controller.
     *
     * @param deadLetterService fallback store
     * @param audit audit logger
     */
    public AdminDlqRestController(DeadLetterService deadLetterService, SecurityAuditLogger audit) {
        this.deadLetterService = deadLetterService;
        this.audit = audit;
    }

    /**
     * Lists retained dead-letter entries.
     *
     * @param limit maximum entries
     * @return retained entries
     */
    @Operation(summary = "List dead-letter fallback entries",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponse(responseCode = "200", description = "Retained entries")
    @GetMapping
    public ResponseEntity<List<DeadLetterService.DlqEntry>> list(
            @RequestParam(name = "limit", defaultValue = "" + DEFAULT_LIMIT) int limit) {
        return ResponseEntity.ok(deadLetterService.list(limit));
    }

    /**
     * Replays retained dead-letter entries through the publishing route.
     *
     * @param limit maximum entries
     * @param authentication current administrator
     * @return replay summary
     */
    @Operation(summary = "Replay dead-letter fallback entries",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponse(responseCode = "200", description = "Replay completed")
    @PostMapping("/replay")
    public ResponseEntity<Map<String, Object>> replay(
            @RequestParam(name = "limit", defaultValue = "" + DEFAULT_LIMIT) int limit,
            Authentication authentication) {
        int replayed = deadLetterService.replay(limit);
        String username = authentication == null ? "unknown" : authentication.getName();
        audit.adminAction("dlq_replay", username, correlationId(), "replayed=" + replayed);
        LOG.info("dlq_replay_completed by={} replayed={}", username, replayed);
        return ResponseEntity.ok(Map.of("status", "SUCCESS", "replayed", replayed));
    }

    private String correlationId() {
        String correlationId = MDC.get(MdcKeys.CORRELATION_ID);
        return correlationId == null ? "unknown" : correlationId;
    }
}
