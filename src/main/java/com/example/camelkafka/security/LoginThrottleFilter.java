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
import com.example.camelkafka.config.SecurityHardeningProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Locale;

/**
 * Rejects form-login attempts while a username or client address is locked.
 *
 * <p>The filter runs before Spring Security's authentication filter, so a
 * locked identity never reaches the password encoder. A lockout returns HTTP
 * 429 with a {@code Retry-After} header; the login page renders a dedicated
 * message for browsers.</p>
 *
 * <p>Form parameters are normally decoded by the servlet container, outside
 * any body wrapper. An oversized form body is therefore rejected from its
 * declared {@code Content-Length} first, and is then re-read through a bounded
 * wrapper that decodes the parameters itself. A chunked request, or one with a
 * forged length, is rejected before {@code getParameter()} can parse it.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class LoginThrottleFilter extends OncePerRequestFilter {

    /** Query parameter indicating a locked account. */
    public static final String LOCKED_PARAMETER = "locked";

    /** Form content type whose parameters are decoded by the servlet container. */
    private static final String FORM_CONTENT_TYPE = "application/x-www-form-urlencoded";

    private final LoginAttemptService attempts;
    private final ClientIpResolver clientIpResolver;
    private final SecurityAuditLogger audit;
    private final long maxRequestBytes;

    /**
     * Creates the filter with the shared client-address resolver.
     *
     * @param attempts login attempt tracker
     * @param clientIpResolver shared trusted-proxy aware resolver
     * @param audit audit logger
     * @param hardening externalized request limits
     */
    @Autowired
    public LoginThrottleFilter(LoginAttemptService attempts,
                               ClientIpResolver clientIpResolver,
                               SecurityAuditLogger audit,
                               SecurityHardeningProperties hardening) {
        this.attempts = attempts;
        this.clientIpResolver = clientIpResolver;
        this.audit = audit;
        this.maxRequestBytes = hardening.getMaxRequestBytes();
    }

    /**
     * Creates the filter for direct construction with externalized limits.
     *
     * @param attempts login attempt tracker
     * @param hardening externalized request limits
     * @param audit audit logger
     */
    public LoginThrottleFilter(LoginAttemptService attempts,
                               SecurityHardeningProperties hardening,
                               SecurityAuditLogger audit) {
        this(attempts, new ClientIpResolver(hardening.getTrustedProxyRanges()), audit, hardening);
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
        HttpServletRequest forwarded = request;
        if (ApiPaths.LOGIN.equals(request.getServletPath()) && "POST".equalsIgnoreCase(request.getMethod())) {
            if (isFormEncoded(request)) {
                if (request.getContentLengthLong() > maxRequestBytes) {
                    response.sendError(HttpStatus.PAYLOAD_TOO_LARGE.value(), "Request body too large");
                    return;
                }
                try {
                    forwarded = new FormBodyRequestWrapper(request, maxRequestBytes);
                } catch (SizeLimitingInputStream.PayloadTooLargeException ex) {
                    response.sendError(HttpStatus.PAYLOAD_TOO_LARGE.value(), "Request body too large");
                    return;
                }
            }
            String username = forwarded.getParameter("username");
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
        filterChain.doFilter(forwarded, response);
    }

    private boolean isFormEncoded(HttpServletRequest request) {
        String contentType = request.getContentType();
        return contentType != null
                && contentType.toLowerCase(Locale.ROOT).startsWith(FORM_CONTENT_TYPE);
    }

    private boolean isBrowser(HttpServletRequest request) {
        String accept = request.getHeader("Accept");
        return (accept != null && accept.contains("text/html")) || isFormEncoded(request);
    }
}
