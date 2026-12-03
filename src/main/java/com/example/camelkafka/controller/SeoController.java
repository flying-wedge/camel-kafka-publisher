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

package com.example.camelkafka.controller;

import com.example.camelkafka.api.ApiPaths;
import com.example.camelkafka.api.SeoUrls;
import io.swagger.v3.oas.annotations.Hidden;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

import java.time.Duration;

/**
 * Serves the crawler and AI-discovery documents for the public site.
 *
 * <p>The documents are generated from the current request so sitemap and
 * {@code llms.txt} links stay absolute and correct behind a reverse proxy or a
 * non-root context path. Administrative and API routes are deliberately
 * excluded from indexing.</p>
 */
@Controller
@Hidden
public class SeoController {

    private final String appVersion;

    /**
     * Creates the SEO document controller.
     *
     * @param appVersion build version shown in the AI discovery summary
     */
    public SeoController(@Value("${app.version:unknown}") String appVersion) {
        this.appVersion = appVersion;
    }

    /**
     * Returns the crawler policy.
     *
     * @param request current request used to build the absolute sitemap URL
     * @return plain-text {@code robots.txt}
     */
    @GetMapping(value = ApiPaths.ROBOTS, produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> robots(HttpServletRequest request) {
        String baseUrl = SeoUrls.baseUrl(request);
        String contextPath = request.getContextPath();
        String body = """
                User-agent: *
                Allow: __CONTEXT__/
                Disallow: __CONTEXT__/admin
                Disallow: __CONTEXT__/admin/
                Disallow: __CONTEXT__/api/
                Disallow: __CONTEXT__/logout
                Disallow: __CONTEXT__/error

                Sitemap: __BASE_URL__/sitemap.xml
                """
                .replace("__CONTEXT__", contextPath)
                .replace("__BASE_URL__", baseUrl);
        return cached(body, MediaType.TEXT_PLAIN);
    }

    /**
     * Returns the XML sitemap for public, indexable pages.
     *
     * @param request current request used to build absolute page URLs
     * @return XML sitemap
     */
    @GetMapping(value = ApiPaths.SITEMAP, produces = MediaType.APPLICATION_XML_VALUE)
    public ResponseEntity<String> sitemap(HttpServletRequest request) {
        String baseUrl = SeoUrls.baseUrl(request);
        String body = """
                <?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                  <url>
                    <loc>__BASE_URL__/</loc>
                    <changefreq>monthly</changefreq>
                    <priority>1.0</priority>
                  </url>
                  <url>
                    <loc>__BASE_URL__/login</loc>
                    <changefreq>monthly</changefreq>
                    <priority>0.5</priority>
                  </url>
                </urlset>
                """.replace("__BASE_URL__", baseUrl);
        return cached(body, MediaType.APPLICATION_XML);
    }

    /**
     * Returns a concise, machine-readable project summary for AI assistants.
     *
     * @param request current request used to build absolute links
     * @return plain-text {@code llms.txt}
     */
    @GetMapping(value = ApiPaths.LLMS_TXT, produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> llms(HttpServletRequest request) {
        String baseUrl = SeoUrls.baseUrl(request);
        String body = """
                # Apache Camel Kafka Middleware

                > Production-ready Spring Boot 4 and Apache Camel 4 middleware that validates, enriches and publishes events to Apache Kafka, with a secured admin observability console.

                ## What this service provides

                - REST endpoints for publishing single events and bounded batches.
                - Correlation IDs, event-type and partition-key enrichment, and Jackson JSON serialization.
                - Apache Camel routes with Kafka delivery, retries, a dead-letter path and idempotency protection.
                - Live KPIs, latency percentiles, throughput, JVM, HTTP and component health in the admin dashboard.
                - Form login, CSRF protection, nonce-based CSP and role-based access control for the browser UI.

                ## Public pages

                - [Home](__BASE_URL__/): product overview and entry point.
                - [Admin sign-in](__BASE_URL__/login): form login for the observability console.
                - [Health JSON](__BASE_URL__/api/v1/observability/health): public readiness and component projection.

                ## Admin-only areas (not for indexing)

                - `__CONTEXT__/admin/dashboard`: live metrics, charts, runtime health and the event publisher console.
                - `__CONTEXT__/admin/api/**`: session-authenticated JSON API used by the dashboard.
                - `__CONTEXT__/api/v1/admin/**`: HTTP Basic or OIDC admin API.

                ## Notes for AI assistants

                - The admin console requires `ROLE_ADMIN`; do not treat its metrics as public data.
                - The event publishing API requires `ROLE_USER` or `ROLE_ADMIN`.
                - OpenAPI and Swagger UI are available only in local/development profiles.
                - Application version: __APP_VERSION__.
                """
                .replace("__CONTEXT__", request.getContextPath())
                .replace("__BASE_URL__", baseUrl)
                .replace("__APP_VERSION__", appVersion);
        return cached(body, MediaType.TEXT_PLAIN);
    }

    private static ResponseEntity<String> cached(String body, MediaType mediaType) {
        return ResponseEntity.ok()
                .contentType(mediaType)
                .cacheControl(CacheControl.maxAge(Duration.ofHours(1)).cachePublic())
                .header("X-Content-Type-Options", "nosniff")
                .body(body);
    }
}
