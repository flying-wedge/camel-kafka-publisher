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
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - LoginAttemptService")
class LoginAttemptServiceTest {

    private SecurityHardeningProperties properties;
    private LoginAttemptService service;

    @BeforeEach
    void setUp() {
        properties = new SecurityHardeningProperties();
        properties.setLoginMaxAttempts(3);
        properties.setLoginLockoutMs(60_000L);
        properties.setLoginAttemptWindowMs(60_000L);
        service = new LoginAttemptService(properties, new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("Locks the username/address pair and the address after the failure threshold")
    void locksAfterThreshold() {
        service.recordFailure("admin", "192.0.2.1");
        service.recordFailure("admin", "192.0.2.1");
        assertThat(service.isLocked("admin", "192.0.2.1")).isFalse();

        service.recordFailure("admin", "192.0.2.1");

        assertThat(service.isLocked("admin", "192.0.2.1")).isTrue();
        // The username counter is scoped to the source address, so an
        // attacker cannot lock the real administrator out from another host.
        assertThat(service.isLocked("ADMIN", "198.51.100.1")).isFalse();
        assertThat(service.isLocked("someone-else", "192.0.2.1")).isTrue();
        assertThat(service.retryAfterSeconds("admin", "192.0.2.1")).isPositive();
    }

    @Test
    @DisplayName("Clears lockout state after a successful login")
    void successClearsState() {
        service.recordFailure("admin", "192.0.2.1");
        service.recordFailure("admin", "192.0.2.1");
        service.recordFailure("admin", "192.0.2.1");

        service.recordSuccess("admin", "192.0.2.1");

        assertThat(service.isLocked("admin", "192.0.2.1")).isFalse();
        assertThat(service.retryAfterSeconds("admin", "192.0.2.1")).isZero();
    }

    @Test
    @DisplayName("Keeps usernames independent")
    void usernamesAreIndependent() {
        service.recordFailure("alice", "192.0.2.1");
        service.recordFailure("alice", "192.0.2.1");
        service.recordFailure("alice", "192.0.2.1");

        assertThat(service.isLocked("bob", "198.51.100.2")).isFalse();
    }
}
