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
import com.example.camelkafka.config.SecurityProperties;
import com.example.camelkafka.config.SecurityStartupValidator;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.LoginThrottleFilter;
import com.example.camelkafka.security.SecurityAuditLogger;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - security edge cases")
class SecurityEdgeCasesTest {

    @Test
    @DisplayName("Rejects a missing user object")
    void rejectsMissingUser() {
        SecurityProperties properties = new SecurityProperties();
        properties.setAdmin(null);
        MockEnvironment environment = new MockEnvironment();

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("admin.username");
    }

    @Test
    @DisplayName("Rejects a blank password even in local profiles")
    void rejectsBlankPasswordLocally() {
        SecurityProperties properties = new SecurityProperties();
        SecurityProperties.User admin = new SecurityProperties.User();
        admin.setUsername("admin");
        admin.setPassword(" ");
        admin.setRoles(java.util.List.of("ADMIN"));
        properties.setAdmin(admin);
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("local");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("password");
    }

    @Test
    @DisplayName("Null proxy ranges are normalised to an empty list")
    void normalisesNullProxyRanges() {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setTrustedProxyRanges(null);
        assertThat(properties.getTrustedProxyRanges()).isEmpty();
    }

    @Test
    @DisplayName("Login throttle passes non-login and GET requests")
    void passesNonLoginRequests() throws Exception {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        LoginAttemptService attempts = new LoginAttemptService(properties, new SimpleMeterRegistry());
        LoginThrottleFilter filter = new LoginThrottleFilter(attempts, properties,
                new SecurityAuditLogger(new SimpleMeterRegistry()));
        boolean[] getInvoked = {false};
        boolean[] otherInvoked = {false};

        MockHttpServletRequest get = new MockHttpServletRequest("GET", "/login");
        get.setServletPath("/login");
        MockHttpServletResponse getResponse = new MockHttpServletResponse();
        filter.doFilter(get, getResponse, (request, response) -> getInvoked[0] = true);

        MockHttpServletRequest other = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        other.setServletPath("/api/v1/events/publish");
        MockHttpServletResponse otherResponse = new MockHttpServletResponse();
        filter.doFilter(other, otherResponse, (request, response) -> otherInvoked[0] = true);

        assertThat(getInvoked[0]).as("GET /login reaches the chain").isTrue();
        assertThat(getResponse.getStatus()).isEqualTo(200);
        assertThat(otherInvoked[0]).as("non-login POST reaches the chain").isTrue();
        assertThat(otherResponse.getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Locked non-browser clients receive HTTP 429")
    void lockedApiClientGets429() throws Exception {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(1);
        LoginAttemptService attempts = new LoginAttemptService(properties, new SimpleMeterRegistry());
        attempts.recordFailure("admin", "192.0.2.1");
        LoginThrottleFilter filter = new LoginThrottleFilter(attempts, properties,
                new SecurityAuditLogger(new SimpleMeterRegistry()));
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/login");
        request.setServletPath("/login");
        request.setRemoteAddr("192.0.2.1");
        request.setParameter("username", "admin");
        request.addHeader("Accept", "application/json");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, (req, res) -> {
            // not reached
        });

        assertThat(response.getStatus()).isEqualTo(429);
    }
}
