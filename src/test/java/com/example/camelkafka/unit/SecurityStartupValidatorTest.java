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
    @DisplayName("Rejects a __Host- session cookie when secure is false")
    void rejectsHostCookieWithoutSecureFlag() {
        SecurityProperties properties = properties("admin", "admin123", "user", "user123");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("local");
        environment.setProperty("server.servlet.session.cookie.name", "__Host-CKSESSION");
        environment.setProperty("server.servlet.session.cookie.secure", "false");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("secure=true");
    }

    @Test
    @DisplayName("Rejects a __Host- session cookie with a non-root path or domain")
    void rejectsInvalidHostCookieAttributes() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");
        environment.setProperty("management.server.port", "8081");
        environment.setProperty("server.port", "8080");
        environment.setProperty("server.servlet.session.cookie.name", "__Host-CKSESSION");
        environment.setProperty("server.servlet.session.cookie.secure", "true");
        environment.setProperty("server.servlet.session.cookie.path", "/admin");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cookie.path=/");

        environment.setProperty("server.servlet.session.cookie.path", "/");
        environment.setProperty("server.servlet.session.cookie.domain", "example.com");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not configure");
    }

    @Test
    @DisplayName("Rejects empty or unprefixed production session cookie names")
    void rejectsInsecureProductionCookieNames() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("prod");
        environment.setProperty("management.server.port", "8081");
        environment.setProperty("server.port", "8080");
        environment.setProperty("server.servlet.session.cookie.secure", "true");
        environment.setProperty("server.servlet.session.cookie.name", " ");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not be empty");

        environment.setProperty("server.servlet.session.cookie.name", "JSESSIONID");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("__Host- or __Secure- prefix");
    }

    @Test
    @DisplayName("Accepts hardened production and local session cookie defaults")
    void acceptsSecureSessionCookieDefaults() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment production = new MockEnvironment();
        production.setActiveProfiles("prod");
        production.setProperty("management.server.port", "8081");
        production.setProperty("server.port", "8080");
        production.setProperty("server.servlet.session.cookie.name", "__Host-CKSESSION");
        production.setProperty("server.servlet.session.cookie.path", "/");
        production.setProperty("server.servlet.session.cookie.secure", "true");

        assertThatCode(() -> new SecurityStartupValidator(properties, production).afterPropertiesSet())
                .doesNotThrowAnyException();

        SecurityProperties localProperties = properties("admin", "admin123", "user", "user123");
        MockEnvironment local = new MockEnvironment();
        local.setActiveProfiles("local");
        local.setProperty("server.servlet.session.cookie.name", "JSESSIONID");
        local.setProperty("server.servlet.session.cookie.secure", "false");

        assertThatCode(() -> new SecurityStartupValidator(localProperties, local).afterPropertiesSet())
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Rejects unprefixed session cookies outside local development profiles")
    void rejectsUnprefixedCookieOutsideLocalProfiles() {
        SecurityProperties properties = properties("admin", "a-very-long-random-password",
                "publisher", "another-long-random-password");
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles("qa");
        environment.setProperty("management.server.port", "8081");
        environment.setProperty("server.port", "8080");
        environment.setProperty("server.servlet.session.cookie.name", "JSESSIONID");
        environment.setProperty("server.servlet.session.cookie.secure", "true");

        assertThatThrownBy(() -> new SecurityStartupValidator(properties, environment).afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("__Host- or __Secure- prefix");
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
