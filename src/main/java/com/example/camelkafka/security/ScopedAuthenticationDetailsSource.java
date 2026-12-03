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

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.security.authentication.AuthenticationDetailsSource;
import org.springframework.security.web.authentication.WebAuthenticationDetails;
import org.springframework.stereotype.Component;

/**
 * Builds authentication details that keep browser and machine-API lockouts
 * separate and preserve the forwarded-header chain for client resolution.
 */
@Component
public final class ScopedAuthenticationDetailsSource
        implements AuthenticationDetailsSource<HttpServletRequest, WebAuthenticationDetails> {

    /** Prefix of all machine-API endpoints. */
    private static final String API_PATH_PREFIX = "/api/";

    /**
     * Creates the shared details source.
     */
    public ScopedAuthenticationDetailsSource() {
        // Spring instantiates this component.
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public WebAuthenticationDetails buildDetails(HttpServletRequest context) {
        String uri = context.getServletPath();
        if (uri == null || uri.isEmpty()) {
            uri = context.getRequestURI();
        }
        String scope = uri != null && uri.startsWith(API_PATH_PREFIX)
                ? LoginAttemptService.SCOPE_API : LoginAttemptService.SCOPE_BROWSER;
        return new ScopedWebAuthenticationDetails(context, scope);
    }
}
