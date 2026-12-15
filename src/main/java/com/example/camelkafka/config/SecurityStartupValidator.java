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

package com.example.camelkafka.config;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Fails startup when production credentials are missing or still use the
 * well-known local defaults.
 *
 * <p>Bean validation already rejects blank values. This guard additionally
 * rejects weak shared defaults outside local/development profiles, because a
 * deployment that silently falls back to {@code admin/admin123} is a critical
 * security defect.</p>
 */
@Component
public class SecurityStartupValidator implements InitializingBean {

    private static final Set<String> WEAK_PASSWORDS = Set.of(
            SecurityProperties.LEGACY_ADMIN_PASSWORD,
            SecurityProperties.LEGACY_USER_PASSWORD,
            "password", "changeme", "change-me", "secret", "admin", "user");

    /** Profiles that explicitly opt in to development defaults. */
    private static final Set<String> DEVELOPMENT_PROFILES = Set.of("local", "dev", "test");

    /** Profiles that must never receive development defaults. */
    private static final Set<String> PRODUCTION_PROFILES = Set.of("prod", "production", "staging");

    /** Management endpoints that are too sensitive for an anonymous port. */
    private static final Set<String> DANGEROUS_MANAGEMENT_ENDPOINTS = Set.of(
            "env", "configprops", "beans", "loggers", "heapdump", "threaddump", "shutdown", "jolokia");

    /** Example-value prefixes that must never become real credentials. */
    private static final List<String> PLACEHOLDER_PREFIXES = List.of("replace-with-", "change-me", "your-");

    /** Default session cookie names per environment class. */
    private static final String DEFAULT_SESSION_COOKIE_NAME = "JSESSIONID";
    private static final String PRODUCTION_SESSION_COOKIE_NAME = "__Host-CKSESSION";

    private final SecurityProperties properties;
    private final Environment environment;

    /**
     * Creates the validator.
     *
     * @param properties bound security properties
     * @param environment Spring environment used to inspect active profiles
     */
    public SecurityStartupValidator(SecurityProperties properties, Environment environment) {
        this.properties = properties;
        this.environment = environment;
    }

    /**
     * Validates credentials after the properties have been bound.
     */
    @Override
    public void afterPropertiesSet() {
        // Only an explicitly activated development profile may use the
        // well-known credentials. Spring's `spring.profiles.default` can make
        // `local` active without anyone opting in; checking the active-profile
        // list keeps a bare `java -jar` fail-closed while preserving the
        // documented `-Dspring-boot.run.profiles=local` development flow.
        List<String> activeProfiles = List.of(environment.getActiveProfiles()).stream()
                .map(profile -> profile.toLowerCase(Locale.ROOT))
                .toList();
        boolean production = activeProfiles.stream().anyMatch(PRODUCTION_PROFILES::contains);
        boolean local = !production && activeProfiles.stream().anyMatch(DEVELOPMENT_PROFILES::contains);
        validate("admin", properties.getAdmin(), local);
        validate("user", properties.getUser(), local);
        if (!local) {
            requireDedicatedManagementPort();
            requireSafeManagementExposure();
        }
        validateSessionCookie(!local);
        if (properties.getAdmin().getUsername().equalsIgnoreCase(properties.getUser().getUsername())) {
            throw new IllegalStateException(
                    "APP_SECURITY_ADMIN_USERNAME and APP_SECURITY_USER_USERNAME must differ");
        }
    }

    private void requireDedicatedManagementPort() {
        String managementPortValue = environment.getProperty("management.server.port", "8081");
        String serverPortValue = environment.getProperty("server.port", "8080");
        int managementPort = parsePort(managementPortValue, "management.server.port");
        int serverPort = parsePort(serverPortValue, "server.port");
        if (managementPort <= 0 || managementPort == serverPort) {
            throw new IllegalStateException("Management endpoints must use a dedicated, non-zero port outside "
                    + "local development. Set MANAGEMENT_PORT to a port different from SERVER_PORT.");
        }
    }

    private void requireSafeManagementExposure() {
        String exposure = environment.getProperty("management.endpoints.web.exposure.include", "");
        for (String endpoint : exposure.split(",")) {
            String name = endpoint.trim().toLowerCase(Locale.ROOT);
            if ("*".equals(name) || DANGEROUS_MANAGEMENT_ENDPOINTS.contains(name)) {
                throw new IllegalStateException("Refusing to expose sensitive management endpoint '" + name
                        + "' outside local development. Limit MANAGEMENT_ENDPOINTS to health,prometheus.");
            }
        }
    }

    private void validateSessionCookie(boolean hardenedEnvironment) {
        String defaultName = hardenedEnvironment ? PRODUCTION_SESSION_COOKIE_NAME : DEFAULT_SESSION_COOKIE_NAME;
        String configuredName = environment.getProperty("server.servlet.session.cookie.name", defaultName);
        String cookieName = configuredName == null ? "" : configuredName.trim();
        boolean secure = Boolean.parseBoolean(
                environment.getProperty("server.servlet.session.cookie.secure", "true").trim());
        String path = environment.getProperty("server.servlet.session.cookie.path", "/");
        String domain = environment.getProperty("server.servlet.session.cookie.domain", "");

        if (!StringUtils.hasText(cookieName)) {
            throw new IllegalStateException("server.servlet.session.cookie.name must not be empty");
        }
        boolean hostPrefixed = cookieName.startsWith("__Host-");
        boolean securePrefixed = cookieName.startsWith("__Secure-");
        if ((hostPrefixed || securePrefixed) && !secure) {
            throw new IllegalStateException("Session cookie name '" + cookieName
                    + "' requires server.servlet.session.cookie.secure=true");
        }
        if (hostPrefixed) {
            if (path == null || !"/".equals(path.trim())) {
                throw new IllegalStateException("__Host- session cookies require "
                        + "server.servlet.session.cookie.path=/");
            }
            if (StringUtils.hasText(domain)) {
                throw new IllegalStateException("__Host- session cookies must not configure "
                        + "server.servlet.session.cookie.domain");
            }
        }
        if (hardenedEnvironment) {
            if (!hostPrefixed && !securePrefixed) {
                throw new IllegalStateException("Production session cookie name '" + cookieName
                        + "' must use a __Host- or __Secure- prefix. Set SESSION_COOKIE_NAME "
                        + "to a secure cookie name or leave the production default.");
            }
            if (!secure) {
                throw new IllegalStateException("Production session cookies require "
                        + "server.servlet.session.cookie.secure=true");
            }
        }
    }

    private static int parsePort(String value, String property) {
        try {
            return Integer.parseInt(value == null ? "" : value.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalStateException("Invalid " + property + " value: '" + value + "'", ex);
        }
    }

    private void validate(String label, SecurityProperties.User user, boolean local) {
        if (user == null || !StringUtils.hasText(user.getUsername())) {
            throw new IllegalStateException("Missing app.security." + label + ".username");
        }
        if (!StringUtils.hasText(user.getPassword())) {
            throw new IllegalStateException("Missing app.security." + label + ".password");
        }
        if (local) {
            return;
        }
        String normalizedUsername = user.getUsername().trim().toLowerCase(Locale.ROOT);
        String normalizedPassword = user.getPassword().trim().toLowerCase(Locale.ROOT);
        if (isPlaceholder(normalizedUsername) || isPlaceholder(normalizedPassword)) {
            throw new IllegalStateException("Refusing to start with a placeholder credential for '"
                    + label + "': example values such as 'replace-with-...', 'change-me...' and 'your-...' "
                    + "must be replaced with real APP_SECURITY_" + label.toUpperCase(Locale.ROOT)
                    + "_USERNAME / PASSWORD values outside local development profiles.");
        }
        if (WEAK_PASSWORDS.contains(normalizedPassword)) {
            throw new IllegalStateException("Refusing to start with a well-known default password for '"
                    + user.getUsername() + "'. Set APP_SECURITY_" + label.toUpperCase(Locale.ROOT)
                    + "_PASSWORD to a strong secret.");
        }
        if (user.getPassword().length() < 12) {
            throw new IllegalStateException("Password for '" + user.getUsername()
                    + "' must be at least 12 characters outside local development profiles.");
        }
    }

    private static boolean isPlaceholder(String normalized) {
        return PLACEHOLDER_PREFIXES.stream().anyMatch(normalized::startsWith);
    }
}
