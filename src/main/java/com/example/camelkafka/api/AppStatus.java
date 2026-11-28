package com.example.camelkafka.api;

/**
 * Status values shared by API responses, message metrics and health output.
 */
public final class AppStatus {

    /** Successful event publication. */
    public static final String SUCCESS = "SUCCESS";

    /** Failed event publication. */
    public static final String FAILED = "FAILED";

    /** Healthy component or service. */
    public static final String UP = "UP";

    /** Unhealthy component or service. */
    public static final String DOWN = "DOWN";

    /** Component that is partially available. */
    public static final String DEGRADED = "DEGRADED";

    /** Status that could not be determined. */
    public static final String UNKNOWN = "UNKNOWN";

    /** Camel context state once routes are running. */
    public static final String STARTED = "Started";

    /**
     * Prevents instantiation of this constants holder.
     */
    private AppStatus() {
        // Constants only.
    }
}
