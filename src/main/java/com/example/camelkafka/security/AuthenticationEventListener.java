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

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;
import org.springframework.security.authentication.event.AbstractAuthenticationFailureEvent;
import org.springframework.security.authentication.event.AuthenticationSuccessEvent;
import org.springframework.security.oauth2.server.resource.authentication.BearerTokenAuthenticationToken;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.authentication.WebAuthenticationDetails;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Bridges Spring Security authentication events to the login attempt tracker
 * and audit log.
 *
 * <p>The client address is resolved with the same trusted-proxy component used
 * by the request-protection filters, so failures and lockout checks always use
 * the same key. Browser and machine-API attempts are recorded in separate
 * namespaces.</p>
 */
@Component
public class AuthenticationEventListener {

    private final LoginAttemptService attempts;
    private final SecurityAuditLogger audit;
    private final ClientIpResolver clientIpResolver;

    /**
     * Creates the listener for direct construction without trusted proxies.
     *
     * @param attempts failed-login tracker
     * @param audit audit logger
     */
    public AuthenticationEventListener(LoginAttemptService attempts, SecurityAuditLogger audit) {
        this(attempts, audit, new ClientIpResolver(List.of()));
    }

    /**
     * Creates the listener with the shared client-address resolver.
     *
     * @param attempts failed-login tracker
     * @param audit audit logger
     * @param clientIpResolver shared trusted-proxy aware resolver
     */
    @Autowired
    public AuthenticationEventListener(LoginAttemptService attempts,
                                       SecurityAuditLogger audit,
                                       ClientIpResolver clientIpResolver) {
        this.attempts = attempts;
        this.audit = audit;
        this.clientIpResolver = clientIpResolver;
    }

    /**
     * Records a failed authentication.
     *
     * @param event failure event
     */
    @EventListener
    public void onFailure(AbstractAuthenticationFailureEvent event) {
        String username = event.getAuthentication().getName();
        Object details = event.getAuthentication().getDetails();
        if (event.getAuthentication() instanceof BearerTokenAuthenticationToken || isBearer(details)) {
            // OIDC failures are owned by the identity provider; never feed them
            // into the local counter or they could throttle unrelated clients.
            audit.authentication("login_failure", username, resolveClient(details), "bearer_token");
            return;
        }
        String client = resolveClient(details);
        String scope = resolveScope(details);
        attempts.recordFailure(scope, username, client);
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
        Object details = event.getAuthentication().getDetails();
        if (event.getAuthentication() instanceof JwtAuthenticationToken || isBearer(details)) {
            return;
        }
        String client = resolveClient(details);
        String scope = resolveScope(details);
        attempts.recordSuccess(scope, username, client);
        audit.authentication("login_success", username, client, "authenticated");
    }

    private boolean isBearer(Object details) {
        return details instanceof ScopedWebAuthenticationDetails scoped && scoped.isBearer();
    }

    private String resolveScope(Object details) {
        return details instanceof ScopedWebAuthenticationDetails scoped
                ? scoped.getScope() : LoginAttemptService.SCOPE_BROWSER;
    }

    private String resolveClient(Object details) {
        if (details instanceof ScopedWebAuthenticationDetails scoped) {
            return clientIpResolver.resolve(scoped.getRemoteAddress(), scoped.getForwardedFor());
        }
        if (details instanceof WebAuthenticationDetails webDetails) {
            return clientIpResolver.resolve(webDetails.getRemoteAddress(), null);
        }
        return "unknown";
    }
}
