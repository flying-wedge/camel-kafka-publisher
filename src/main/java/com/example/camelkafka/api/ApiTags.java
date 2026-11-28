package com.example.camelkafka.api;

/**
 * OpenAPI tag names shared by controller annotations and the document
 * definition.
 */
public final class ApiTags {

    /** Event publishing endpoints. */
    public static final String EVENT_PUBLISHING = "Event Publishing";

    /** Administrative metrics endpoints. */
    public static final String ADMIN_METRICS = "Admin Metrics";

    /** Observability endpoints. */
    public static final String OBSERVABILITY = "Observability";

    /** Server-rendered administration pages. */
    public static final String ADMIN_UI = "Admin UI";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiTags() {
        // Constants only.
    }
}
