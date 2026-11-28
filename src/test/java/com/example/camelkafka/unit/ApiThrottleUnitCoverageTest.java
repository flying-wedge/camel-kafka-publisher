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

import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.security.ApiAuthenticationThrottleFilter;
import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.SecurityAuditLogger;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@DisplayName("Unit Tests - machine API authentication throttle")
class ApiThrottleUnitCoverageTest {

    @Test
    @DisplayName("Passes requests that do not carry a well-formed Basic credential")
    void passesNonBasicRequests() throws Exception {
        ApiAuthenticationThrottleFilter filter = new ApiAuthenticationThrottleFilter(
                attempts(5), new ClientIpResolver(List.of()), mock(SecurityAuditLogger.class));
        AtomicBoolean invoked = new AtomicBoolean();

        for (String authorization : java.util.Arrays.asList(
                null, "Bearer valid-token", "Basic", "BasicdXNlcjpwYXNz")) {
            MockHttpServletRequest request = request("203.0.113.9", null, authorization);
            MockHttpServletResponse response = new MockHttpServletResponse();
            filter.doFilter(request, response, (req, res) -> invoked.set(true));
            assertThat(response.getStatus()).isEqualTo(200);
        }
        assertThat(invoked.get()).isTrue();
    }

    @Test
    @DisplayName("Passes empty, oversized and undecodable Basic credentials")
    void passesUndecodableCredentials() throws Exception {
        ApiAuthenticationThrottleFilter filter = new ApiAuthenticationThrottleFilter(
                attempts(5), new ClientIpResolver(List.of()), mock(SecurityAuditLogger.class));
        String oversized = Base64.getEncoder().encodeToString(new byte[6145]);
        for (String authorization : List.of("Basic ", "Basic !!!", basic("nocolon"), basic(":password"),
                "Basic " + oversized)) {
            AtomicBoolean invoked = new AtomicBoolean();
            filter.doFilter(request("203.0.113.9", null, authorization), new MockHttpServletResponse(),
                    (req, res) -> invoked.set(true));
            assertThat(invoked.get()).as(authorization).isTrue();
        }
    }

    @Test
    @DisplayName("Rejects a locked username before the filter chain with a Retry-After header")
    void rejectsLockedUsername() throws Exception {
        LoginAttemptService attempts = attempts(1);
        attempts.recordFailure(LoginAttemptService.SCOPE_API, "admin", "203.0.113.9");
        SecurityAuditLogger audit = mock(SecurityAuditLogger.class);
        ApiAuthenticationThrottleFilter filter =
                new ApiAuthenticationThrottleFilter(attempts, new ClientIpResolver(List.of()), audit);
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean invoked = new AtomicBoolean();

        filter.doFilter(request("203.0.113.9", null, basic("admin:password")), response,
                (req, res) -> invoked.set(true));

        assertThat(response.getStatus()).isEqualTo(429);
        assertThat(response.getHeader("Retry-After")).isNotBlank();
        assertThat(invoked.get()).isFalse();
        verify(audit).authentication("api_login_locked", "admin", "203.0.113.9", "attempts_exceeded");
    }

    @Test
    @DisplayName("Uses the forwarded client behind a trusted proxy for lockout checks and audit")
    void rejectsLockedClientBehindProxy() throws Exception {
        LoginAttemptService attempts = attempts(1);
        attempts.recordFailure(LoginAttemptService.SCOPE_API, "robot", "198.51.100.7");
        SecurityAuditLogger audit = mock(SecurityAuditLogger.class);
        ApiAuthenticationThrottleFilter filter = new ApiAuthenticationThrottleFilter(
                attempts, new ClientIpResolver(List.of("10.0.0.0/8")), audit);
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request("10.0.0.5", "198.51.100.7, 10.0.0.9", basic("robot:secret")), response,
                (req, res) -> {
                    // a locked client must never reach the authentication filter
                });

        assertThat(response.getStatus()).isEqualTo(429);
        verify(audit).authentication("api_login_locked", "robot", "198.51.100.7", "attempts_exceeded");
    }

    @Test
    @DisplayName("Passes valid credentials for an unlocked API client without auditing a lockout")
    void passesUnlockedCredential() throws Exception {
        SecurityAuditLogger audit = mock(SecurityAuditLogger.class);
        ApiAuthenticationThrottleFilter filter = new ApiAuthenticationThrottleFilter(
                attempts(5), new ClientIpResolver(List.of()), audit);
        AtomicBoolean invoked = new AtomicBoolean();

        filter.doFilter(request("203.0.113.9", null, basic("user:password")), new MockHttpServletResponse(),
                (req, res) -> invoked.set(true));

        assertThat(invoked.get()).isTrue();
        verifyNoInteractions(audit);
    }

    private static LoginAttemptService attempts(int maxAttempts) {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(maxAttempts);
        return new LoginAttemptService(properties, new SimpleMeterRegistry());
    }

    private static String basic(String credentials) {
        return "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    }

    private static MockHttpServletRequest request(String remoteAddr, String forwardedFor, String authorization) {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setRemoteAddr(remoteAddr);
        if (forwardedFor != null) {
            request.addHeader(ClientIpResolver.FORWARDED_FOR_HEADER, forwardedFor);
        }
        if (authorization != null) {
            request.addHeader("Authorization", authorization);
        }
        return request;
    }
}
