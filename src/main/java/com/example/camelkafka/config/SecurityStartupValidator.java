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
import org.springframework.core.env.Profiles;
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

    /** Example-value prefixes that must never become real credentials. */
    private static final List<String> PLACEHOLDER_PREFIXES = List.of("replace-with-", "change-me", "your-");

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
        boolean local = environment.acceptsProfiles(Profiles.of("local", "dev", "test"));
        validate("admin", properties.getAdmin(), local);
        validate("user", properties.getUser(), local);
        if (properties.getAdmin().getUsername().equalsIgnoreCase(properties.getUser().getUsername())) {
            throw new IllegalStateException(
                    "APP_SECURITY_ADMIN_USERNAME and APP_SECURITY_USER_USERNAME must differ");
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
