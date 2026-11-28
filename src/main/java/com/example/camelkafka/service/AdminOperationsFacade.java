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

import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.security.SecurityAuditLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Shared implementation of administrative operations used by both the browser
 * API and the machine API.
 *
 * <p>Authentication and response serialization stay in the controllers; limit
 * validation, reset gating and security auditing are performed here so both
 * paths behave identically.</p>
 */
public final class AdminOperationsFacade {

    /** Response key carrying an operation status. */
    public static final String RESPONSE_STATUS = "status";

    /** Successful operation status shared by admin responses. */
    public static final String STATUS_SUCCESS = "SUCCESS";

    /** Confirmation message returned after a metrics reset. */
    public static final String MESSAGE_METRICS_RESET = "Message processing metrics have been reset";

    /** Response key carrying a human-readable message. */
    public static final String RESPONSE_MESSAGE = "message";

    /** Maximum number of DLQ entries an admin request may affect. */
    public static final int MAX_DLQ_LIMIT = 1000;

    private static final Logger LOG = LoggerFactory.getLogger(AdminOperationsFacade.class);

    /**
     * Prevents instantiation of this facade.
     */
    private AdminOperationsFacade() {
        // Static facade only.
    }

    /**
     * Bounds an administrator-supplied limit.
     *
     * @param limit supplied limit
     * @param defaultLimit limit to use when the supplied value is not positive
     * @return positive limit capped at {@link #MAX_DLQ_LIMIT}
     */
    public static int normalizeLimit(int limit, int defaultLimit) {
        int base = limit > 0 ? limit : defaultLimit;
        return Math.max(1, Math.min(base, MAX_DLQ_LIMIT));
    }

    /**
     * Lists retained dead-letter entries.
     *
     * @param deadLetterService fallback store
     * @param limit supplied limit
     * @param defaultLimit default limit
     * @return retained entries, newest first
     */
    public static List<DeadLetterService.DlqEntry> listDeadLetters(
            DeadLetterService deadLetterService, int limit, int defaultLimit) {
        return deadLetterService.list(normalizeLimit(limit, defaultLimit));
    }

    /**
     * Replays dead-letter entries and audits the outcome.
     *
     * @param deadLetterService fallback store
     * @param audit audit logger, which may be {@code null} outside Spring
     * @param limit supplied limit
     * @param defaultLimit default limit
     * @param username authenticated principal
     * @return replay summary
     */
    public static Map<String, Object> replayDeadLetters(DeadLetterService deadLetterService,
                                                        SecurityAuditLogger audit, int limit,
                                                        int defaultLimit, String username) {
        int replayed = deadLetterService.replay(normalizeLimit(limit, defaultLimit));
        auditAction(audit, "dlq_replay", username, "replayed=" + replayed);
        LOG.info("dlq_replay_requested by={} replayed={}", username, replayed);
        return Map.of(RESPONSE_STATUS, STATUS_SUCCESS, "replayed", replayed);
    }

    /**
     * Resets in-memory metrics when the hardening switch allows it.
     *
     * @param metricsService metrics to reset
     * @param hardening reset switch
     * @param audit audit logger, which may be {@code null} outside Spring
     * @param username authenticated principal
     * @return confirmation body, or empty when the operation is disabled
     */
    public static Optional<Map<String, Object>> resetMetrics(MessageMetricsService metricsService,
                                                             SecurityHardeningProperties hardening,
                                                             SecurityAuditLogger audit, String username) {
        if (!hardening.isAllowMetricsReset()) {
            auditAction(audit, "metrics_reset", username, "denied");
            LOG.warn("admin_metrics_reset_rejected user={} reason=disabled", username);
            return Optional.empty();
        }
        metricsService.resetMetrics();
        auditAction(audit, "metrics_reset", username, STATUS_SUCCESS);
        return Optional.of(Map.of(RESPONSE_STATUS, STATUS_SUCCESS,
                RESPONSE_MESSAGE, MESSAGE_METRICS_RESET));
    }

    private static void auditAction(SecurityAuditLogger audit, String action, String username, String outcome) {
        if (audit != null) {
            String correlationId = MDC.get(MdcKeys.CORRELATION_ID);
            audit.adminAction(action, username == null ? "unknown" : username,
                    correlationId == null ? "unknown" : correlationId, outcome);
        }
    }
}
