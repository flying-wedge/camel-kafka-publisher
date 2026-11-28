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
import org.springframework.security.web.authentication.WebAuthenticationDetails;

import java.util.Objects;

/**
 * Authentication details that carry the forwarded chain and lockout namespace.
 *
 * <p>Spring Security's default details only expose the socket peer address,
 * which does not match the address used by the request-protection filters
 * behind a trusted proxy. Capturing the header at authentication time lets the
 * event listener resolve the client once with the shared resolver.</p>
 */
public final class ScopedWebAuthenticationDetails extends WebAuthenticationDetails {

    private static final long serialVersionUID = 1L;

    /** Authorization scheme used by a bearer-token request. */
    private static final String BEARER_SCHEME = "Bearer";

    /** Lockout namespace captured at authentication time. */
    private final String scope;
    /** Raw forwarding chain captured from the request. */
    private final String forwardedFor;
    /** Whether the request carried an OIDC bearer credential. */
    private final boolean bearer;

    /**
     * Captures the request attributes needed for scoped lockout keying.
     *
     * @param request current HTTP request
     * @param scope lockout namespace, see {@link LoginAttemptService#SCOPE_BROWSER}
     */
    public ScopedWebAuthenticationDetails(HttpServletRequest request, String scope) {
        super(request);
        this.scope = scope;
        this.forwardedFor = request.getHeader(ClientIpResolver.FORWARDED_FOR_HEADER);
        String authorization = request.getHeader("Authorization");
        this.bearer = authorization != null
                && authorization.regionMatches(true, 0, BEARER_SCHEME, 0, BEARER_SCHEME.length())
                && authorization.length() > BEARER_SCHEME.length()
                && Character.isWhitespace(authorization.charAt(BEARER_SCHEME.length()));
    }

    /**
     * Returns the lockout namespace for this authentication.
     *
     * @return lockout scope
     */
    public String getScope() {
        return scope;
    }

    /**
     * Returns the raw forwarding chain captured from the request.
     *
     * @return X-Forwarded-For header value, or {@code null}
     */
    public String getForwardedFor() {
        return forwardedFor;
    }

    /**
     * Returns whether this is an OIDC bearer-token authentication.
     *
     * @return {@code true} for bearer requests, whose failures are not throttled locally
     */
    public boolean isBearer() {
        return bearer;
    }

    /**
     * Compares the scope and forwarded chain in addition to the socket details.
     *
     * @param other object to compare
     * @return whether both details describe the same authentication request
     */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ScopedWebAuthenticationDetails that) || !super.equals(other)) {
            return false;
        }
        return bearer == that.bearer
                && Objects.equals(scope, that.scope)
                && Objects.equals(forwardedFor, that.forwardedFor);
    }

    /**
     * Returns a hash consistent with {@link #equals(Object)}.
     *
     * @return hash code
     */
    @Override
    public int hashCode() {
        return 31 * super.hashCode() + Objects.hash(scope, forwardedFor, bearer);
    }
}
