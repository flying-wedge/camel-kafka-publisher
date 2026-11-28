package com.example.camelkafka.api;

/**
 * HTTP paths and MVC patterns used by controllers and the security filter
 * chain.
 *
 * <p>The constants are compile-time values so they can be referenced directly
 * from {@code @RequestMapping}, {@code @GetMapping} and Spring Security path
 * matchers.</p>
 */
public final class ApiPaths {

    /** Versioned API prefix. */
    public static final String API_V1 = "/api/v1";

    /** Event publishing controller base path. */
    public static final String EVENTS = API_V1 + "/events";

    /** Single-event publishing path. */
    public static final String PUBLISH = "/publish";

    /** Batch publishing path. */
    public static final String PUBLISH_BATCH = "/publish/batch";

    /** Admin controller base path. */
    public static final String ADMIN = API_V1 + "/admin";

    /** Admin metrics path. */
    public static final String ADMIN_METRICS = "/metrics";

    /** Admin metrics reset path. */
    public static final String ADMIN_METRICS_RESET = "/metrics/reset";

    /** Full admin observability snapshot path. */
    public static final String ADMIN_OBSERVABILITY = "/admin/observability";

    /** Public health projection path relative to the API base. */
    public static final String OBSERVABILITY_HEALTH = "/observability/health";

    /** Full public health projection path used by security matchers. */
    public static final String OBSERVABILITY_HEALTH_FULL = API_V1 + OBSERVABILITY_HEALTH;

    /** Login page path. */
    public static final String LOGIN = "/login";

    /** Login failure redirect. */
    public static final String LOGIN_ERROR = "/login?error=true";

    /** Logout success redirect. */
    public static final String LOGIN_LOGOUT = "/login?logout=true";

    /** Logout endpoint. */
    public static final String LOGOUT = "/logout";

    /** Admin dashboard root path. */
    public static final String ADMIN_ROOT = "/admin";

    /** Admin dashboard path. */
    public static final String ADMIN_DASHBOARD = "/admin/dashboard";

    /** Swagger UI entry point. */
    public static final String SWAGGER_UI = "/swagger-ui.html";

    /** Swagger UI static resource pattern. */
    public static final String SWAGGER_UI_ALL = "/swagger-ui/**";

    /** OpenAPI JSON path. */
    public static final String API_DOCS = "/v3/api-docs";

    /** OpenAPI JSON sub-resource pattern. */
    public static final String API_DOCS_ALL = "/v3/api-docs/**";

    /** OpenAPI YAML path. */
    public static final String API_DOCS_YAML = "/v3/api-docs.yaml";

    /** Actuator health path. */
    public static final String ACTUATOR_HEALTH = "/actuator/health";

    /** Actuator health sub-resource pattern. */
    public static final String ACTUATOR_HEALTH_ALL = "/actuator/health/**";

    /** Actuator info path. */
    public static final String ACTUATOR_INFO = "/actuator/info";

    /** Prometheus scrape path. */
    public static final String ACTUATOR_PROMETHEUS = "/actuator/prometheus";

    /** WebJar resource pattern. */
    public static final String WEBJARS_ALL = "/webjars/**";

    /** Favicon path. */
    public static final String FAVICON = "/favicon.ico";

    /** CSS resource pattern. */
    public static final String CSS_ALL = "/css/**";

    /** JavaScript resource pattern. */
    public static final String JS_ALL = "/js/**";

    /** Error page path. */
    public static final String ERROR = "/error";

    /** All API requests, used for CSRF exclusions. */
    public static final String API_ALL = "/api/**";

    /** All admin pages. */
    public static final String ADMIN_ALL = "/admin/**";

    /** All admin API requests. */
    public static final String ADMIN_API_ALL = "/api/v1/admin/**";

    /** All event API requests. */
    public static final String EVENTS_ALL = "/api/v1/events/**";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiPaths() {
        // Constants only.
    }
}
