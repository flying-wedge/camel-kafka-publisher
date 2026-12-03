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

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/**
 * Builds absolute URLs for canonical links, social metadata, sitemaps and the
 * AI-friendly project summary.
 *
 * <p>Absolute URLs are derived from the current request so deployments behind a
 * context path or a trusted reverse proxy do not need a second configuration
 * value. Spring Boot's {@code forward-headers-strategy} controls whether
 * forwarded headers influence the result.</p>
 */
public final class SeoUrls {

    /** Model attribute carrying the canonical URL of the current page. */
    public static final String MODEL_CANONICAL_URL = "canonicalUrl";

    /** Model attribute carrying the public site root URL. */
    public static final String MODEL_SITE_URL = "siteUrl";

    /** Model attribute carrying the application version. */
    public static final String MODEL_APP_VERSION = "appVersion";

    /**
     * Prevents instantiation of this constants and URL helper class.
     */
    private SeoUrls() {
        // Static helpers only.
    }

    /**
     * Returns the public site root without a trailing slash.
     *
     * @param request current request used to resolve scheme, host and context path
     * @return absolute site root, for example {@code https://example.com}
     */
    public static String baseUrl(HttpServletRequest request) {
        return ServletUriComponentsBuilder.fromContextPath(request)
                .build()
                .toUriString()
                .replaceAll("/+$", "");
    }

    /**
     * Returns the canonical absolute URL of the current request without its
     * query string.
     *
     * @param request current request
     * @return absolute canonical URL, for example {@code https://example.com/login}
     */
    public static String canonical(HttpServletRequest request) {
        return ServletUriComponentsBuilder.fromRequestUri(request)
                .replaceQuery(null)
                .build()
                .toUriString();
    }
}
