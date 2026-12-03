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

import com.example.camelkafka.config.SecurityProperties;
import com.example.camelkafka.config.SecurityStartupValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - SecurityStartupValidator")
class SecurityStartupValidatorTest {

    @Test
    @DisplayName("Accepts the well-known local defaults only in local profiles")
    void acceptsLocalDefaultsLocally() {
        SecurityProperties properties = properties("admin", "admin123", "user", "user123");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("local");

        assertThatCode(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Fails startup for default credentials when the local profile was not opted into")
    void rejectsImplicitLocalDefaults() {
        SecurityProperties properties = properties("admin", "admin123", "user", "user123");
        MockEnvironment environment = new MockEnvironment();
        environment.setDefaultProfiles("local");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("well-known default password");
    }

    @Test
    @DisplayName("Fails startup for default credentials outside local profiles")
    void rejectsDefaultsInProduction() {
        SecurityProperties properties = properties("admin", "admin123", "user", "user123");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("well-known default password");
    }

    @Test
    @DisplayName("Fails startup for short production passwords")
    void rejectsShortPasswords() {
        SecurityProperties properties = properties("admin", "short", "publisher", "another-short");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least 12 characters");
    }

    @Test
    @DisplayName("Accepts strong production credentials")
    void acceptsStrongCredentials() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");

        assertThatCode(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Rejects development defaults when a production profile is also active")
    void rejectsMixedProductionAndLocalProfiles() {
        SecurityProperties properties = properties("admin", "admin123", "user", "user123");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod", "local");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("well-known default password");
    }

    @Test
    @DisplayName("Rejects dangerous management endpoint exposure outside local development")
    void rejectsDangerousManagementExposure() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");
        environment.setProperty("management.server.port", "8081");
        environment.setProperty("server.port", "8080");
        environment.setProperty("management.endpoints.web.exposure.include", "health,env");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("sensitive management endpoint");
    }

    @Test
    @DisplayName("Fails startup when management endpoints are collapsed onto the application port")
    void rejectsCollapsedManagementPort() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");
        environment.setProperty("management.server.port", "8080");
        environment.setProperty("server.port", "8080");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("dedicated, non-zero port");
    }

    @Test
    @DisplayName("Accepts a dedicated management port in production")
    void acceptsDedicatedManagementPort() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");
        environment.setProperty("management.server.port", "8081");
        environment.setProperty("server.port", "8080");

        assertThatCode(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Rejects duplicate usernames")
    void rejectsDuplicateUsernames() {
        SecurityProperties properties = properties("same", "a-very-long-random-password",
                "same", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must differ");
    }

    private SecurityProperties properties(String adminName, String adminPassword,
                                          String userName, String userPassword) {
        SecurityProperties properties = new SecurityProperties();
        SecurityProperties.User admin = new SecurityProperties.User();
        admin.setUsername(adminName);
        admin.setPassword(adminPassword);
        admin.setRoles(List.of("ADMIN", "USER"));
        SecurityProperties.User user = new SecurityProperties.User();
        user.setUsername(userName);
        user.setPassword(userPassword);
        user.setRoles(List.of("USER"));
        properties.setAdmin(admin);
        properties.setUser(user);
        return properties;
    }
}
