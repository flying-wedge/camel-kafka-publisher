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

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Narrowly scoped brute-force gate for the stateless machine-API chain.
 *
 * <p>Only requests carrying a Basic credential are inspected; OIDC bearer
 * requests, public health probes and unauthenticated non-API traffic pass
 * through untouched. Lockout state lives in the API namespace of
 * {@link LoginAttemptService}, so a failed Basic request can never lock the
 * dashboard user with the same name. A locked attempt returns 429 with
 * {@code Retry-After} before the password encoder is invoked.</p>
 */
public final class ApiAuthenticationThrottleFilter extends OncePerRequestFilter {

    /** Authorization scheme handled by this filter. */
    private static final String BASIC_SCHEME = "Basic";

    /** Upper bound for a Basic credential header before decoding it. */
    private static final int MAX_CREDENTIAL_LENGTH = 8192;

    private final LoginAttemptService attempts;
    private final ClientIpResolver clientIpResolver;
    private final SecurityAuditLogger audit;

    /**
     * Creates the API-chain throttle.
     *
     * @param attempts login attempt tracker
     * @param clientIpResolver shared trusted-proxy aware resolver
     * @param audit audit logger
     */
    public ApiAuthenticationThrottleFilter(LoginAttemptService attempts,
                                           ClientIpResolver clientIpResolver,
                                           SecurityAuditLogger audit) {
        this.attempts = attempts;
        this.clientIpResolver = clientIpResolver;
        this.audit = audit;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String header = request.getHeader("Authorization");
        if (header == null || !header.regionMatches(true, 0, BASIC_SCHEME, 0, BASIC_SCHEME.length())
                || header.length() <= BASIC_SCHEME.length()
                || !Character.isWhitespace(header.charAt(BASIC_SCHEME.length()))) {
            filterChain.doFilter(request, response);
            return;
        }
        String username = decodeUsername(header);
        if (username == null) {
            filterChain.doFilter(request, response);
            return;
        }
        String client = clientIpResolver.resolve(request.getRemoteAddr(),
                request.getHeader(ClientIpResolver.FORWARDED_FOR_HEADER));
        if (attempts.isLocked(LoginAttemptService.SCOPE_API, username, client)) {
            long retryAfter = attempts.retryAfterSeconds(LoginAttemptService.SCOPE_API, username, client);
            audit.authentication("api_login_locked", username, client, "attempts_exceeded");
            response.setHeader("Retry-After", String.valueOf(retryAfter));
            response.sendError(HttpStatus.TOO_MANY_REQUESTS.value(), "Too many failed API login attempts");
            return;
        }
        filterChain.doFilter(request, response);
    }

    private static String decodeUsername(String header) {
        String encoded = header.substring(BASIC_SCHEME.length()).trim();
        if (encoded.isEmpty() || encoded.length() > MAX_CREDENTIAL_LENGTH) {
            return null;
        }
        try {
            String decoded = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
            int separator = decoded.indexOf(':');
            return separator <= 0 ? null : decoded.substring(0, separator);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }
}
