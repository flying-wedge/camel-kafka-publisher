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

import org.springframework.context.event.EventListener;
import org.springframework.security.authentication.event.AbstractAuthenticationFailureEvent;
import org.springframework.security.authentication.event.AuthenticationSuccessEvent;
import org.springframework.security.web.authentication.WebAuthenticationDetails;
import org.springframework.stereotype.Component;

/**
 * Bridges Spring Security authentication events to the login attempt tracker
 * and audit log.
 */
@Component
public class AuthenticationEventListener {

    private final LoginAttemptService attempts;
    private final SecurityAuditLogger audit;

    /**
     * Creates the listener.
     *
     * @param attempts failed-login tracker
     * @param audit audit logger
     */
    public AuthenticationEventListener(LoginAttemptService attempts, SecurityAuditLogger audit) {
        this.attempts = attempts;
        this.audit = audit;
    }

    /**
     * Records a failed authentication.
     *
     * @param event failure event
     */
    @EventListener
    public void onFailure(AbstractAuthenticationFailureEvent event) {
        String username = event.getAuthentication().getName();
        String client = resolveClient(event);
        attempts.recordFailure(username, client);
        audit.authentication("login_failure", username, client, event.getException().getClass().getSimpleName());
    }

    /**
     * Clears failure state after a successful authentication.
     *
     * @param event success event
     */
    @EventListener
    public void onSuccess(AuthenticationSuccessEvent event) {
        String username = event.getAuthentication().getName();
        String client = resolveClient(event.getAuthentication().getDetails());
        attempts.recordSuccess(username, client);
        audit.authentication("login_success", username, client, "authenticated");
    }

    private String resolveClient(AbstractAuthenticationFailureEvent event) {
        return resolveClient(event.getAuthentication().getDetails());
    }

    private String resolveClient(Object details) {
        if (details instanceof WebAuthenticationDetails webDetails) {
            return webDetails.getRemoteAddress();
        }
        return "unknown";
    }
}
