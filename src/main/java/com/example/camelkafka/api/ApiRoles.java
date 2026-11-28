package com.example.camelkafka.api;

/**
 * Role names used by the security configuration and role checks.
 */
public final class ApiRoles {

    /** Spring Security role prefix. */
    public static final String ROLE_PREFIX = "ROLE_";

    /** Administrative role without the prefix. */
    public static final String ADMIN = "ADMIN";

    /** Regular publishing role without the prefix. */
    public static final String USER = "USER";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiRoles() {
        // Constants only.
    }
}
