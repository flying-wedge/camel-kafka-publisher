package com.example.camelkafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * Externalized credentials and role assignments for the in-memory security
 * users.
 *
 * <p>Every value can be overridden with an environment variable through the
 * placeholders declared in {@code application.yml}. Passwords are hashed with
 * BCrypt at startup and are never logged.</p>
 */
@ConfigurationProperties(prefix = "app.security")
public class SecurityProperties {

    /** Administrative user configuration. */
    private User admin = new User();

    /** Regular publishing user configuration. */
    private User user = new User();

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
     * One configurable in-memory user.
     */
    public static class User {

        /** Login name. */
        private String username;

        /** Plain-text password from configuration; hashed with BCrypt at startup. */
        private String password;

        /** Role names without the {@code ROLE_} prefix. */
        private List<String> roles = new ArrayList<>();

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
