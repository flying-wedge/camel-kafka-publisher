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
import com.example.camelkafka.security.AuthenticationEventListener;
import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.SecurityAuditLogger;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.authentication.event.AuthenticationFailureBadCredentialsEvent;
import org.springframework.security.authentication.event.AuthenticationSuccessEvent;
import org.springframework.security.core.Authentication;
import org.springframework.security.web.authentication.WebAuthenticationDetails;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - authentication audit and resolver branches")
class AuthenticationEdgeCasesTest {

    private LoginAttemptService attempts;
    private AuthenticationEventListener listener;

    @BeforeEach
    void setUp() {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(2);
        attempts = new LoginAttemptService(properties, new SimpleMeterRegistry());
        listener = new AuthenticationEventListener(attempts,
                new SecurityAuditLogger(new SimpleMeterRegistry()));
    }

    @Test
    @DisplayName("Records failures and successes with web details")
    void recordsWebAuthenticationEvents() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setRemoteAddr("192.0.2.10");
        UsernamePasswordAuthenticationToken authentication = UsernamePasswordAuthenticationToken.authenticated(
                "admin", "n/a", List.of());
        authentication.setDetails(new WebAuthenticationDetails(request));

        listener.onFailure(new AuthenticationFailureBadCredentialsEvent(authentication,
                new BadCredentialsException("bad")));
        assertThat(attempts.retryAfterSeconds("admin", "192.0.2.10")).isZero();

        listener.onSuccess(new AuthenticationSuccessEvent(authentication));
        assertThat(attempts.isLocked("admin", "192.0.2.10")).isFalse();
    }

    @Test
    @DisplayName("Uses an unknown client for non-web authentication details")
    void handlesNonWebDetails() {
        Authentication authentication = UsernamePasswordAuthenticationToken.authenticated(
                "admin", "n/a", List.of());
        listener.onFailure(new AuthenticationFailureBadCredentialsEvent(authentication,
                new BadCredentialsException("bad")));
        listener.onSuccess(new AuthenticationSuccessEvent(authentication));
        assertThat(attempts.isLocked("admin", "unknown")).isFalse();
    }

    @Test
    @DisplayName("Rejects invalid CIDR prefixes")
    void rejectsInvalidCidrPrefixes() {
        ClientIpResolver resolver = new ClientIpResolver(List.of(
                "10.0.0.0/x", "10.0.0.0/-1", "10.0.0.0/33", "999.0.0.0/8"));
        assertThat(resolver.hasTrustedProxies()).isFalse();
    }

    @Test
    @DisplayName("Handles null usernames and addresses")
    void handlesNullIdentity() {
        attempts.recordFailure(null, null);
        attempts.recordFailure(null, null);
        assertThat(attempts.isLocked(null, null)).isTrue();
        attempts.recordSuccess(null, null);
        assertThat(attempts.isLocked(null, null)).isFalse();
        assertThat(attempts.retryAfterSeconds("nobody", "198.51.100.1")).isZero();
    }

    @Test
    @DisplayName("Resets the window after the counting period")
    void resetsWindow() throws InterruptedException {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(2);
        properties.setLoginAttemptWindowMs(1L);
        LoginAttemptService shortWindow = new LoginAttemptService(properties, new SimpleMeterRegistry());
        shortWindow.recordFailure("admin", "192.0.2.1");
        Thread.sleep(5L);
        shortWindow.recordFailure("admin", "192.0.2.1");

        assertThat(shortWindow.isLocked("admin", "192.0.2.1")).isFalse();
    }

    @Test
    @DisplayName("Bounds the tracked identity cache")
    void boundsIdentityCache() {
        for (int index = 0; index < 20_001; index++) {
            attempts.recordFailure("user-" + index, "10.0." + (index / 256) + "." + (index % 256));
        }
        assertThat(attempts.retryAfterSeconds("user-20000", "10.0.78.32")).isZero();
    }

    @Test
    @DisplayName("Treats blank addresses as unknown")
    void blankAddress() {
        attempts.recordFailure("admin", " ");
        assertThat(attempts.isLocked("admin", "unknown")).isFalse();
    }

    @Test
    @DisplayName("Accepts CIDR ranges without a prefix")
    void acceptsRangeWithoutPrefix() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.1", "10.0.0.0/abc"));
        assertThat(resolver.resolve("10.0.0.1", "198.51.100.1")).isEqualTo("198.51.100.1");
    }

    @Test
    @DisplayName("Accepts an IPv6 exact-prefix range")
    void exactPrefixRange() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("2001:db8::1/128"));
        assertThat(resolver.resolve("2001:db8::1", "198.51.100.1")).isEqualTo("198.51.100.1");
        assertThat(resolver.resolve("2001:db8::2", "198.51.100.1")).isEqualTo("2001:db8::2");
    }
}
