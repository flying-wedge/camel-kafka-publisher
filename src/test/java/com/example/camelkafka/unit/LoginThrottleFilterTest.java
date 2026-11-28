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
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.LoginThrottleFilter;
import com.example.camelkafka.security.SecurityAuditLogger;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - LoginThrottleFilter")
class LoginThrottleFilterTest {

    private SecurityHardeningProperties properties;
    private LoginAttemptService attempts;
    private LoginThrottleFilter filter;

    @BeforeEach
    void setUp() {
        properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(1);
        properties.setLoginLockoutMs(60_000L);
        attempts = new LoginAttemptService(properties, new SimpleMeterRegistry());
        SecurityAuditLogger audit = new SecurityAuditLogger(new SimpleMeterRegistry());
        filter = new LoginThrottleFilter(attempts, properties, audit);
    }

    @Test
    @DisplayName("Redirects a locked browser back to the login page with a message")
    void redirectsLockedBrowser() throws Exception {
        attempts.recordFailure("admin", "192.0.2.1");
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/login");
        request.setServletPath("/login");
        request.setRemoteAddr("192.0.2.1");
        request.setContentType("application/x-www-form-urlencoded");
        request.setParameter("username", "admin");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertThat(response.getStatus()).isEqualTo(302);
        assertThat(response.getRedirectedUrl()).isEqualTo("/login?locked=true");
        assertThat(response.getHeader("Retry-After")).isNotNull();
    }

    @Test
    @DisplayName("Passes an unlocked login request to the rest of the chain")
    void passesUnlockedRequest() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/login");
        request.setServletPath("/login");
        request.setRemoteAddr("192.0.2.1");
        request.setParameter("username", "admin");
        MockHttpServletResponse response = new MockHttpServletResponse();
        boolean[] invoked = {false};

        filter.doFilter(request, response, (req, res) -> invoked[0] = true);

        assertThat(invoked[0]).isTrue();
    }
}
