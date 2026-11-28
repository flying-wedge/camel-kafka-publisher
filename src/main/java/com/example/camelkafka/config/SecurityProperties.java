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

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.ArrayList;
import java.util.List;

/**
 * Externalized credentials and role assignments for the in-memory security
 * users.
 *
 * <p>Credentials are mandatory and validated. Local development defaults live
 * in {@code application-local.yml} only; production profiles must supply real
 * secrets, and startup fails for blank or well-known default credentials.
 * Passwords are hashed with BCrypt at startup and are never logged.</p>
 */
@Validated
@ConfigurationProperties(prefix = "app.security")
public class SecurityProperties {

    /** Username shipped by older local-development configurations. */
    public static final String LEGACY_ADMIN_USERNAME = "admin";

    /** Password shipped by older local-development configurations. */
    public static final String LEGACY_ADMIN_PASSWORD = "admin123";

    /** Regular-user password shipped by older local-development configurations. */
    public static final String LEGACY_USER_PASSWORD = "user123";

    /** Administrative user configuration. */
    @Valid
    @NotNull
    private User admin = new User();

    /** Regular publishing user configuration. */
    @Valid
    @NotNull
    private User user = new User();

    /**
     * Whether the login page may display local development credential hints.
     * Enabled only by the local profile.
     */
    private boolean showCredentialHint;

    /**
     * Creates an empty security configuration for Spring's binder.
     */
    public SecurityProperties() {
        // Values are bound from app.security.* properties.
    }

    /**
     * Returns the administrative user configuration.
     *
     * @return admin user
     */
    public User getAdmin() {
        return admin;
    }

    /**
     * Sets the administrative user configuration.
     *
     * @param admin admin user
     */
    public void setAdmin(User admin) {
        this.admin = admin;
    }

    /**
     * Returns the regular publishing user configuration.
     *
     * @return regular user
     */
    public User getUser() {
        return user;
    }

    /**
     * Sets the regular publishing user configuration.
     *
     * @param user regular user
     */
    public void setUser(User user) {
        this.user = user;
    }

    /**
     * Returns whether the login page may show development credential hints.
     *
     * @return {@code true} only in local development
     */
    public boolean isShowCredentialHint() {
        return showCredentialHint;
    }

    /**
     * Sets whether the login page may show development credential hints.
     *
     * @param showCredentialHint whether hints are rendered
     */
    public void setShowCredentialHint(boolean showCredentialHint) {
        this.showCredentialHint = showCredentialHint;
    }

    /**
     * One configurable in-memory user.
     */
    public static class User {

        /** Login name. */
        @NotBlank
        @Size(max = 100)
        @Pattern(regexp = "^[A-Za-z0-9._@-]+$")
        private String username;

        /** Plain-text password from configuration; hashed with BCrypt at startup. */
        @NotBlank
        @Size(min = 6, max = 128)
        private String password;

        /** Role names without the {@code ROLE_} prefix. */
        @NotNull
        @Size(min = 1)
        private List<@NotBlank @Size(max = 50) String> roles = new ArrayList<>();

        /**
         * Creates an empty user for Spring's binder.
         */
        public User() {
            // Values are bound from app.security.* properties.
        }

        /**
         * Returns the login name.
         *
         * @return login name
         */
        public String getUsername() {
            return username;
        }

        /**
         * Sets the login name.
         *
         * @param username login name
         */
        public void setUsername(String username) {
            this.username = username;
        }

        /**
         * Returns the configured plain-text password.
         *
         * @return plain-text password
         */
        public String getPassword() {
            return password;
        }

        /**
         * Sets the configured plain-text password.
         *
         * @param password plain-text password
         */
        public void setPassword(String password) {
            this.password = password;
        }

        /**
         * Returns the configured roles.
         *
         * @return role names
         */
        public List<String> getRoles() {
            return roles;
        }

        /**
         * Sets the configured roles.
         *
         * @param roles role names
         */
        public void setRoles(List<String> roles) {
            this.roles = roles;
        }
    }
}
