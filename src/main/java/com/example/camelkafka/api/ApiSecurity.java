package com.example.camelkafka.api;

/**
 * Security scheme names shared by the OpenAPI document and endpoint
 * annotations.
 */
public final class ApiSecurity {

    /** HTTP Basic security scheme declared in the OpenAPI document. */
    public static final String SCHEME_BASIC_AUTH = "basicAuth";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiSecurity() {
        // Constants only.
    }
}
