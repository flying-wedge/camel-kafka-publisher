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

package com.example.camelkafka.unit;

import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.ScopedAuthenticationDetailsSource;
import com.example.camelkafka.security.ScopedWebAuthenticationDetails;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.web.authentication.WebAuthenticationDetails;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - scoped authentication details")
class ScopedDetailsBranchTest {

    @Test
    @DisplayName("Captures scope, the raw forwarding chain and a bearer credential")
    void capturesRequestAttributes() {
        MockHttpServletRequest request = request("/api/v1/events/publish", "198.51.100.7, 10.0.0.9",
                "Bearer valid-token");
        ScopedWebAuthenticationDetails details =
                new ScopedWebAuthenticationDetails(request, LoginAttemptService.SCOPE_API);

        assertThat(details.getScope()).isEqualTo(LoginAttemptService.SCOPE_API);
        assertThat(details.getForwardedFor()).isEqualTo("198.51.100.7, 10.0.0.9");
        assertThat(details.isBearer()).isTrue();
    }

    @Test
    @DisplayName("Recognises case-insensitive bearer prefixes that end at a whitespace boundary")
    void detectsBearerSchemeBoundaries() {
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, null),
                LoginAttemptService.SCOPE_API).isBearer()).isFalse();
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, "Bearer"),
                LoginAttemptService.SCOPE_API).isBearer()).isFalse();
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, "Bearertoken value"),
                LoginAttemptService.SCOPE_API).isBearer()).isFalse();
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, "Basic dXNlcjpwYXNz"),
                LoginAttemptService.SCOPE_API).isBearer()).isFalse();
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, "bearer token"),
                LoginAttemptService.SCOPE_API).isBearer()).isTrue();
        assertThat(new ScopedWebAuthenticationDetails(request("/api/v1/events", null, "Bearer\ttoken"),
                LoginAttemptService.SCOPE_API).isBearer()).isTrue();
    }

    @Test
    @DisplayName("Equality and hash code include superclass details, scope, chain and bearer flag")
    void equalityIncludesScopeAndForwardedChain() {
        MockHttpServletRequest firstRequest = request("/api/v1/events", "198.51.100.7", "Bearer token");
        MockHttpServletRequest sameRequest = request("/api/v1/events", "198.51.100.7", "Bearer token");
        ScopedWebAuthenticationDetails details =
                new ScopedWebAuthenticationDetails(firstRequest, LoginAttemptService.SCOPE_API);
        ScopedWebAuthenticationDetails same =
                new ScopedWebAuthenticationDetails(sameRequest, LoginAttemptService.SCOPE_API);

        assertThat(details).isEqualTo(details).isEqualTo(same).isNotEqualTo(null).isNotEqualTo("details");
        assertThat(details.hashCode()).isEqualTo(same.hashCode());

        assertThat(details).isNotEqualTo(new ScopedWebAuthenticationDetails(
                request("/api/v1/events", "198.51.100.7", "Bearer token"), LoginAttemptService.SCOPE_BROWSER));
        assertThat(details).isNotEqualTo(new ScopedWebAuthenticationDetails(
                request("/api/v1/events", "198.51.100.8", "Bearer token"), LoginAttemptService.SCOPE_API));
        assertThat(details).isNotEqualTo(new ScopedWebAuthenticationDetails(
                request("/api/v1/events", "198.51.100.7", "Basic dXNlcjpwYXNz"), LoginAttemptService.SCOPE_API));

        MockHttpServletRequest otherPeer = request("/api/v1/events", "198.51.100.7", "Bearer token");
        otherPeer.setRemoteAddr("203.0.113.9");
        assertThat(details).isNotEqualTo(new ScopedWebAuthenticationDetails(
                otherPeer, LoginAttemptService.SCOPE_API));
    }

    @Test
    @DisplayName("Builds API details for machine endpoints and browser details otherwise")
    void selectsScopeFromRequestUri() {
        ScopedAuthenticationDetailsSource source = new ScopedAuthenticationDetailsSource();

        WebAuthenticationDetails apiDetails = source.buildDetails(request("/api/v1/events/publish", null, null));
        assertThat(apiDetails).isInstanceOf(ScopedWebAuthenticationDetails.class);
        assertThat(((ScopedWebAuthenticationDetails) apiDetails).getScope())
                .isEqualTo(LoginAttemptService.SCOPE_API);

        WebAuthenticationDetails browserDetails = source.buildDetails(request("/admin/dashboard", null, null));
        assertThat(((ScopedWebAuthenticationDetails) browserDetails).getScope())
                .isEqualTo(LoginAttemptService.SCOPE_BROWSER);

        MockHttpServletRequest noUri = request("/api/v1/events", null, null);
        noUri.setRequestURI(null);
        assertThat(((ScopedWebAuthenticationDetails) source.buildDetails(noUri)).getScope())
                .isEqualTo(LoginAttemptService.SCOPE_BROWSER);
    }

    @Test
    @DisplayName("Selects the API scope under a non-root context path")
    void selectsApiScopeUnderContextPath() {
        ScopedAuthenticationDetailsSource source = new ScopedAuthenticationDetailsSource();
        MockHttpServletRequest request = request("/app/api/v1/events", null, null);
        request.setContextPath("/app");
        request.setServletPath("/api/v1/events");

        WebAuthenticationDetails details = source.buildDetails(request);

        assertThat(((ScopedWebAuthenticationDetails) details).getScope())
                .isEqualTo(LoginAttemptService.SCOPE_API);
    }

    private static MockHttpServletRequest request(String uri, String forwardedFor, String authorization) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", uri);
        request.setRemoteAddr("192.0.2.10");
        if (forwardedFor != null) {
            request.addHeader(ClientIpResolver.FORWARDED_FOR_HEADER, forwardedFor);
        }
        if (authorization != null) {
            request.addHeader("Authorization", authorization);
        }
        return request;
    }
}
