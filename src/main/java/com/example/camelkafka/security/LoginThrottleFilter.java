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

import com.example.camelkafka.api.ApiPaths;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * Rejects form-login attempts while a username or client address is locked.
 *
 * <p>The filter runs before Spring Security's authentication filter, so a
 * locked identity never reaches the password encoder. A lockout returns HTTP
 * 429 with a {@code Retry-After} header; the login page renders a dedicated
 * message for browsers.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class LoginThrottleFilter extends OncePerRequestFilter {

    /** Query parameter indicating a locked account. */
    public static final String LOCKED_PARAMETER = "locked";

    private final LoginAttemptService attempts;
    private final ClientIpResolver clientIpResolver;
    private final SecurityAuditLogger audit;

    /**
     * Creates the filter.
     *
     * @param attempts login attempt tracker
     * @param hardening trusted proxy ranges
     * @param audit audit logger
     */
    public LoginThrottleFilter(LoginAttemptService attempts,
                               com.example.camelkafka.config.SecurityHardeningProperties hardening,
                               SecurityAuditLogger audit) {
        this.attempts = attempts;
        this.clientIpResolver = new ClientIpResolver(hardening.getTrustedProxyRanges());
        this.audit = audit;
    }

    /**
     * Applies the lockout check to login submissions.
     *
     * @param request current request
     * @param response current response
     * @param filterChain remaining chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when writing the response fails
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        if (ApiPaths.LOGIN.equals(request.getServletPath()) && "POST".equalsIgnoreCase(request.getMethod())) {
            String username = request.getParameter("username");
            String client = clientIpResolver.resolve(request.getRemoteAddr(),
                    request.getHeader(ClientIpResolver.FORWARDED_FOR_HEADER));
            if (attempts.isLocked(username, client)) {
                long retryAfter = attempts.retryAfterSeconds(username, client);
                audit.authentication("login_locked", username, client, "attempts_exceeded");
                response.setHeader("Retry-After", String.valueOf(retryAfter));
                if (isBrowser(request)) {
                    response.sendRedirect(ApiPaths.LOGIN + "?" + LOCKED_PARAMETER + "=true");
                } else {
                    response.sendError(HttpStatus.TOO_MANY_REQUESTS.value(), "Too many failed login attempts");
                }
                return;
            }
        }
        filterChain.doFilter(request, response);
    }

    private boolean isBrowser(HttpServletRequest request) {
        String accept = request.getHeader("Accept");
        String contentType = request.getContentType();
        return (accept != null && accept.contains("text/html"))
                || (contentType != null && contentType.contains("application/x-www-form-urlencoded"));
    }
}
