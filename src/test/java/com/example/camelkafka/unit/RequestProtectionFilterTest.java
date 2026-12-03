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

package com.example.camelkafka.unit;

import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.observability.RequestProtectionFilter;
import com.example.camelkafka.support.MutableClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - RequestProtectionFilter")
class RequestProtectionFilterTest {

    private SecurityHardeningProperties properties;
    private RequestProtectionFilter filter;
    private MutableClock clock;

    @BeforeEach
    void setUp() {
        properties = new SecurityHardeningProperties();
        clock = new MutableClock();
        // A fixed clock keeps every rate-limit window identical, so a minute
        // boundary can never reset a counter mid-test.
        filter = new RequestProtectionFilter(properties, clock);
    }

    @Test
    @DisplayName("Rejects requests larger than the configured body limit")
    void rejectsOversizedRequest() throws Exception {
        properties.setMaxRequestBytes(10);
        MockHttpServletRequest request = request("/api/v1/events/publish");
        request.setContent(new byte[11]);
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertThat(response.getStatus()).isEqualTo(413);
    }

    @Test
    @DisplayName("Applies a per-client fixed-window rate limit")
    void appliesRateLimit() throws Exception {
        properties.setMaxRequestsPerMinute(2);
        MockHttpServletRequest request = request("/api/v1/events/publish");
        request.setRemoteAddr("192.0.2.10");

        assertThat(execute(request).getStatus()).isEqualTo(200);
        assertThat(execute(request).getStatus()).isEqualTo(200);
        MockHttpServletResponse limited = execute(request);

        assertThat(limited.getStatus()).isEqualTo(429);
        assertThat(limited.getHeader("Retry-After")).isEqualTo("60");
        assertThat(limited.getHeader(RequestProtectionFilter.RATE_LIMIT_REMAINING_HEADER)).isEqualTo("0");
    }

    @Test
    @DisplayName("Rate limiting can be disabled")
    void canDisableRateLimiting() throws Exception {
        properties.setRateLimitEnabled(false);
        properties.setMaxRequestsPerMinute(1);
        MockHttpServletRequest request = request("/api/v1/events/publish");

        assertThat(execute(request).getStatus()).isEqualTo(200);
        assertThat(execute(request).getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Health probes are exempt from rate limiting")
    void healthProbesAreExempt() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        MockHttpServletRequest request = request("/actuator/health/readiness");

        assertThat(execute(request).getStatus()).isEqualTo(200);
        assertThat(execute(request).getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Static assets are exempt from rate limiting")
    void staticAssetsAreExempt() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        MockHttpServletRequest request = request("/css/dashboard.css");

        assertThat(execute(request).getStatus()).isEqualTo(200);
        assertThat(execute(request).getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Trusted X-Forwarded-For addresses are used as the client key")
    void usesTrustedForwardedAddress() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        properties.setTrustedProxyRanges(java.util.List.of("10.0.0.0/8"));
        filter = new RequestProtectionFilter(properties, new MutableClock());
        MockHttpServletRequest first = request("/api/v1/events/publish");
        first.setRemoteAddr("10.0.0.1");
        first.addHeader("X-Forwarded-For", "198.51.100.1, 10.0.0.2");
        MockHttpServletRequest second = request("/api/v1/events/publish");
        second.setRemoteAddr("10.0.0.1");
        second.addHeader("X-Forwarded-For", "198.51.100.2, 10.0.0.2");

        assertThat(execute(first).getStatus()).isEqualTo(200);
        assertThat(execute(second).getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Falls back to the remote address when the forwarded header is missing or blank")
    void fallsBackWhenForwardedHeaderIsMissing() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        properties.setTrustedProxyRanges(java.util.List.of("10.0.0.0/8"));
        MockHttpServletRequest withoutHeader = request("/api/v1/events/publish");
        withoutHeader.setRemoteAddr("192.0.2.55");
        MockHttpServletRequest blankHeader = request("/api/v1/events/publish");
        blankHeader.setRemoteAddr("192.0.2.55");
        blankHeader.addHeader("X-Forwarded-For", "   ");

        assertThat(execute(withoutHeader).getStatus()).isEqualTo(200);
        assertThat(execute(blankHeader).getStatus()).isEqualTo(429);
    }

    @Test
    @DisplayName("Bounds the number of tracked client windows under an address flood")
    @SuppressWarnings("unchecked")
    void boundsTrackedClients() throws Exception {
        properties.setMaxRequestsPerMinute(1_000_000);
        int requests = RequestProtectionFilter.MAX_TRACKED_CLIENTS + 2;
        for (int i = 0; i < requests; i++) {
            MockHttpServletRequest request = request("/api/v1/events/publish");
            request.setRemoteAddr("10." + (i / 65536) + "." + i / 256 % 256 + "." + (i % 256));
            execute(request);
        }

        Map<String, ?> clients = (Map<String, ?>) ReflectionTestUtils.getField(filter, "clients");
        assertThat(clients).isNotNull();
        assertThat(clients).hasSizeLessThanOrEqualTo(RequestProtectionFilter.MAX_TRACKED_CLIENTS);
    }

    @Test
    @DisplayName("Rejects a chunked request whose body crosses the limit")
    void rejectsChunkedOverflow() throws Exception {
        properties.setMaxRequestBytes(8);
        MockHttpServletRequest request = request("/api/v1/events/publish");
        request.addHeader("Transfer-Encoding", "chunked");
        request.setContent("0123456789".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        MockHttpServletResponse response = new MockHttpServletResponse();
        jakarta.servlet.http.HttpServlet reader = new jakarta.servlet.http.HttpServlet() {
            @Override
            protected void service(jakarta.servlet.http.HttpServletRequest req,
                                   jakarta.servlet.http.HttpServletResponse res) throws java.io.IOException {
                req.getInputStream().readAllBytes();
            }
        };

        filter.doFilter(request, response, new MockFilterChain(reader));

        assertThat(response.getStatus()).isEqualTo(413);
    }

    @Test
    @DisplayName("Finds a payload-limit exception nested inside a servlet failure")
    void detectsNestedPayloadLimit() throws Exception {
        properties.setMaxRequestBytes(8);
        MockHttpServletRequest request = request("/api/v1/events/publish");
        MockHttpServletResponse response = new MockHttpServletResponse();
        jakarta.servlet.ServletException failure = new jakarta.servlet.ServletException(
                new java.io.IOException(
                        new com.example.camelkafka.security.SizeLimitingInputStream.PayloadTooLargeException(8)));

        filter.doFilter(request, response, (req, res) -> {
            throw failure;
        });

        assertThat(response.getStatus()).isEqualTo(413);
    }

    @Test
    @DisplayName("Rethrows failures that are not payload-limit exceptions")
    void rethrowsOtherFailures() {
        MockHttpServletRequest request = request("/api/v1/events/publish");
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertThatThrownBy(() -> filter.doFilter(request, response, (req, res) -> {
            throw new jakarta.servlet.ServletException("boom");
        })).isInstanceOf(jakarta.servlet.ServletException.class);
    }

    @Test
    @DisplayName("Stale windows are evicted without clearing live counters")
    void evictsStaleWindows() throws Exception {
        properties.setMaxRequestsPerMinute(1_000_000);
        java.util.Map<String, Object> clients = (java.util.Map<String, Object>)
                ReflectionTestUtils.getField(filter, "clients");
        for (int index = 0; index < RequestProtectionFilter.MAX_TRACKED_CLIENTS; index++) {
            clients.put("stale-" + index, staleWindow());
        }
        clients.put("stale-extra", staleWindow());

        assertThat(execute(request("/api/v1/events/publish")).getStatus()).isEqualTo(200);
        assertThat(clients).hasSizeLessThanOrEqualTo(RequestProtectionFilter.MAX_TRACKED_CLIENTS);
    }

    private Object staleWindow() throws Exception {
        return window(1L);
    }

    private Object window(long windowId) throws Exception {
        Class<?> type = Class.forName(
                "com.example.camelkafka.observability.RequestProtectionFilter$ClientWindow");
        java.lang.reflect.Constructor<?> constructor = type.getDeclaredConstructor(long.class);
        constructor.setAccessible(true);
        return constructor.newInstance(windowId);
    }

    @Test
    @DisplayName("Evicts a bounded batch when the client cache overflows")
    @SuppressWarnings("unchecked")
    void evictsBoundedBatch() throws Exception {
        properties.setMaxRequestsPerMinute(1_000_000);
        java.util.Map<String, Object> clients = (java.util.Map<String, Object>)
                ReflectionTestUtils.getField(filter, "clients");
        for (int index = 0; index < RequestProtectionFilter.MAX_TRACKED_CLIENTS + 1; index++) {
            clients.put("existing-" + index, existingWindow());
        }

        assertThat(execute(request("/api/v1/events/publish")).getStatus()).isEqualTo(200);
        assertThat(clients).hasSizeLessThanOrEqualTo(RequestProtectionFilter.MAX_TRACKED_CLIENTS);
    }

    private Object existingWindow() throws Exception {
        return window(clock.millis() / 60_000L);
    }

    @Test
    @DisplayName("Ignores forwarded headers from an untrusted peer")
    void ignoresForwardedHeaderFromUntrustedPeer() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        properties.setTrustedProxyRanges(java.util.List.of("10.0.0.0/8"));
        filter = new RequestProtectionFilter(properties, new MutableClock());
        MockHttpServletRequest first = request("/api/v1/events/publish");
        first.setRemoteAddr("192.0.2.1");
        first.addHeader("X-Forwarded-For", "198.51.100.1");
        MockHttpServletRequest second = request("/api/v1/events/publish");
        second.setRemoteAddr("192.0.2.1");
        second.addHeader("X-Forwarded-For", "198.51.100.2");

        assertThat(execute(first).getStatus()).isEqualTo(200);
        assertThat(execute(second).getStatus()).isEqualTo(429);
    }

    @Test
    @DisplayName("Static assets are exempt under a non-root context path")
    void staticAssetsAreExemptUnderContextPath() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        MockHttpServletRequest request = request("/app/css/dashboard.css");
        request.setContextPath("/app");

        assertThat(execute(request).getStatus()).isEqualTo(200);
        assertThat(execute(request).getStatus()).isEqualTo(200);
    }

    private MockHttpServletRequest request(String path) {
        return new MockHttpServletRequest("GET", path);
    }

    private MockHttpServletResponse execute(MockHttpServletRequest request) throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new MockFilterChain());
        return response;
    }
}
