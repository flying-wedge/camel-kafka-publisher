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

package com.example.camelkafka.security;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Emits a dedicated audit trail for security-relevant administrative actions.
 *
 * <p>Audit records are written to the {@code security.audit} logger so they can
 * be routed to an immutable log store independently of application logs. No
 * secrets or payload contents are recorded.</p>
 */
@Component
public class SecurityAuditLogger {

    /** Logger name reserved for audit events. */
    public static final String AUDIT_LOGGER = "security.audit";

    /** Micrometer counter for administrative actions. */
    public static final String METRIC_ADMIN_ACTIONS = "security.admin.actions";

    private static final Logger AUDIT = LoggerFactory.getLogger(AUDIT_LOGGER);

    private final Counter adminActionCounter;

    /**
     * Creates the audit logger.
     *
     * @param meterRegistry registry receiving the admin action counter
     */
    public SecurityAuditLogger(MeterRegistry meterRegistry) {
        this.adminActionCounter = Counter.builder(METRIC_ADMIN_ACTIONS)
                .description("Administrative actions recorded in the audit trail")
                .register(meterRegistry);
    }

    /**
     * Records an administrative action.
     *
     * @param action stable action name, such as {@code metrics_reset}
     * @param username authenticated principal
     * @param correlationId request correlation identifier
     * @param outcome outcome label
     */
    public void adminAction(String action, String username, String correlationId, String outcome) {
        adminActionCounter.increment();
        AUDIT.info("security_audit event=admin_action action={} user={} correlationId={} outcome={}",
                action, username, correlationId, outcome);
    }

    /**
     * Records an authentication event.
     *
     * @param event event name, such as {@code login_failure}
     * @param username attempted or authenticated username
     * @param clientAddress resolved client address
     * @param detail short non-sensitive detail
     */
    public void authentication(String event, String username, String clientAddress, String detail) {
        AUDIT.info("security_audit event={} user={} client={} detail={}",
                event, bounded(username), clientAddress, detail);
    }

    private static String bounded(String username) {
        String safe = SensitiveDataSanitizer.sanitize(username);
        return safe.substring(0, Math.min(safe.length(), 100));
    }
}
