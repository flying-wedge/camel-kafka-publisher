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

    /** Public landing page path. */
    public static final String HOME = "/";

    /** Login page path. */
    public static final String LOGIN = "/login";

    /** Search-engine crawler policy. */
    public static final String ROBOTS = "/robots.txt";

    /** XML sitemap for public pages. */
    public static final String SITEMAP = "/sitemap.xml";

    /** Machine-readable project summary for AI assistants. */
    public static final String LLMS_TXT = "/llms.txt";

    /** SVG favicon used by the browser UI. */
    public static final String FAVICON_SVG = "/favicon.svg";

    /** Web application manifest used by mobile browsers. */
    public static final String WEB_MANIFEST = "/site.webmanifest";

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

    /** Dedicated session-authenticated browser API used by the dashboard. */
    public static final String ADMIN_BROWSER_API = "/admin/api";

    /** All browser API requests. */
    public static final String ADMIN_BROWSER_API_ALL = ADMIN_BROWSER_API + "/**";

    /** All Actuator endpoints exposed on the management port. */
    public static final String ACTUATOR_ALL = "/actuator/**";

    /** Browser metrics endpoint. */
    public static final String BROWSER_METRICS = "/metrics";

    /** Browser observability endpoint. */
    public static final String BROWSER_OBSERVABILITY = "/observability";

    /** Browser publish endpoint. */
    public static final String BROWSER_PUBLISH = "/publish";

    /** Browser metrics reset endpoint. */
    public static final String BROWSER_METRICS_RESET = "/metrics/reset";

    /** Browser DLQ listing endpoint. */
    public static final String BROWSER_DLQ = "/dlq";

    /** Browser DLQ replay endpoint. */
    public static final String BROWSER_DLQ_REPLAY = "/dlq/replay";

    /** All event API requests. */
    public static final String EVENTS_ALL = "/api/v1/events/**";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiPaths() {
        // Constants only.
    }
}
