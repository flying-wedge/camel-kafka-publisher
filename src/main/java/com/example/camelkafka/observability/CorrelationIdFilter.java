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

package com.example.camelkafka.observability;

import com.example.camelkafka.api.MdcKeys;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Establishes a correlation identifier for every HTTP request, propagates it
 * through SLF4J's MDC and records request telemetry.
 *
 * <p>An incoming {@code X-Correlation-ID} header is reused only when it matches
 * {@link #ALLOWED_CORRELATION_ID}. Otherwise a UUID is generated, so a client
 * cannot inject markup or control characters into response headers or the
 * dashboard. The identifier is echoed on the response and inherited by content
 * written on the same request thread, which includes Camel log statements when
 * Camel MDC propagation is enabled.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 5)
public class CorrelationIdFilter extends OncePerRequestFilter {

    /** Request and response header carrying the correlation identifier. */
    public static final String CORRELATION_ID_HEADER = "X-Correlation-ID";

    /** SLF4J MDC key used for the correlation identifier. */
    public static final String MDC_CORRELATION_ID = MdcKeys.CORRELATION_ID;

    /** SLF4J MDC key used for the HTTP method. */
    public static final String MDC_HTTP_METHOD = MdcKeys.HTTP_METHOD;

    /** SLF4J MDC key used for the request path. */
    public static final String MDC_HTTP_PATH = MdcKeys.HTTP_PATH;

    /**
     * Strict format accepted for caller-supplied correlation identifiers.
     * Quotes, angle brackets, whitespace and control characters are rejected.
     */
    public static final Pattern ALLOWED_CORRELATION_ID = Pattern.compile("^[A-Za-z0-9._:-]{1,128}$");

    /** Canonical metric label used when no handler pattern is available. */
    public static final String UNMATCHED_URI = "/other";

    private static final Logger LOG = LoggerFactory.getLogger(CorrelationIdFilter.class);

    private final ObservabilityMetrics observabilityMetrics;

    /**
     * Creates the filter.
     *
     * @param observabilityMetrics sink for request telemetry
     */
    public CorrelationIdFilter(ObservabilityMetrics observabilityMetrics) {
        this.observabilityMetrics = observabilityMetrics;
    }

    /**
     * Applies correlation and telemetry around the remaining filter chain.
     *
     * @param request current HTTP request
     * @param response current HTTP response
     * @param filterChain remaining filter chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when writing the response fails
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String correlationId = resolveCorrelationId(request);
        String method = request.getMethod();
        String path = request.getRequestURI();

        MDC.put(MDC_CORRELATION_ID, correlationId);
        MDC.put(MDC_HTTP_METHOD, method);
        MDC.put(MDC_HTTP_PATH, path);
        response.setHeader(CORRELATION_ID_HEADER, correlationId);

        long startNanos = System.nanoTime();
        int status = HttpServletResponse.SC_INTERNAL_SERVER_ERROR;
        try {
            filterChain.doFilter(request, response);
            status = response.getStatus();
        } catch (ServletException | IOException ex) {
            LOG.error("http_request_failed method={} path={} correlationId={}",
                    method, path, correlationId, ex);
            throw ex;
        } finally {
            long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
            observabilityMetrics.record(method, resolveMetricUri(request, path), status, durationMs);

            if (status >= 400) {
                LOG.warn("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            } else if ("GET".equalsIgnoreCase(method)) {
                LOG.debug("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            } else {
                LOG.info("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            }

            MDC.remove(MDC_CORRELATION_ID);
            MDC.remove(MDC_HTTP_METHOD);
            MDC.remove(MDC_HTTP_PATH);
        }
    }

    private String resolveCorrelationId(HttpServletRequest request) {
        String candidate = request.getHeader(CORRELATION_ID_HEADER);
        if (StringUtils.hasText(candidate)) {
            String trimmed = candidate.trim();
            if (ALLOWED_CORRELATION_ID.matcher(trimmed).matches()) {
                return trimmed;
            }
        }
        return UUID.randomUUID().toString();
    }

    /**
     * Returns a bounded metric label for the request.
     *
     * <p>Spring's best-matching pattern (for example
     * {@code /api/v1/events/publish}) is used when available. Unmatched paths
     * collapse into a small number of buckets so an attacker cannot create an
     * unbounded number of Micrometer tag values.</p>
     *
     * @param request current request
     * @param path raw request path
     * @return bounded URI label
     */
    public static String resolveMetricUri(HttpServletRequest request, String path) {
        Object pattern = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
        if (pattern instanceof String value && !value.isBlank() && !"/**".equals(value)) {
            return value;
        }
        if (path == null) {
            return UNMATCHED_URI;
        }
        if (path.startsWith("/actuator/")) {
            return "/actuator/**";
        }
        if (path.startsWith("/css/") || path.startsWith("/js/") || path.startsWith("/webjars/")) {
            return "/static/**";
        }
        return UNMATCHED_URI;
    }
}
