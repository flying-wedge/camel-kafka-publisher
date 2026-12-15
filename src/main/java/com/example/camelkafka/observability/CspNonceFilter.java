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

package com.example.camelkafka.observability;

import com.example.camelkafka.config.SecurityHardeningProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * Generates a per-request CSP nonce and publishes the Content-Security-Policy
 * header.
 *
 * <p>Scripts must reference the nonce, which allows inline template scripts
 * without enabling {@code script-src 'unsafe-inline'}.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 8)
public class CspNonceFilter extends OncePerRequestFilter {
    /** Request attribute carrying the nonce for Thymeleaf rendering. */
    public static final String NONCE_ATTRIBUTE = "cspNonce";

    /** Response header carrying the policy. */
    public static final String HEADER_NAME = "Content-Security-Policy";

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int NONCE_BYTES = 16;

    private final boolean upgradeInsecureRequests;

    /**
     * Creates the CSP nonce filter without {@code upgrade-insecure-requests}.
     */
    public CspNonceFilter() {
        this.upgradeInsecureRequests = false;
    }

    /**
     * Creates the CSP nonce filter using the configured hardening settings.
     *
     * @param properties hardening properties controlling the CSP directives
     */
    @Autowired
    public CspNonceFilter(SecurityHardeningProperties properties) {
        this.upgradeInsecureRequests = properties != null && properties.isCspUpgradeInsecureRequests();
    }

    /**
     * Attaches a fresh nonce to the request and the CSP response header.
     *
     * @param request current request
     * @param response current response
     * @param filterChain downstream chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when the chain cannot be invoked
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String nonce = newNonce();
        request.setAttribute(NONCE_ATTRIBUTE, nonce);
        response.setHeader(HEADER_NAME, buildPolicy(nonce));
        filterChain.doFilter(request, response);
    }

    private static String newNonce() {
        byte[] bytes = new byte[NONCE_BYTES];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private String buildPolicy(String nonce) {
        String policy = "default-src 'self'; "
                + "script-src 'self' 'nonce-" + nonce + "'; "
                + "style-src 'self'; "
                + "style-src-attr 'none'; "
                + "img-src 'self' data:; "
                + "connect-src 'self'; "
                + "form-action 'self'; "
                + "base-uri 'self'; "
                + "object-src 'none'; "
                + "frame-ancestors 'none'; "
                + "worker-src 'none'";
        return upgradeInsecureRequests
                ? policy + "; upgrade-insecure-requests"
                : policy;
    }
}
