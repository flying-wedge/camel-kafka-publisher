package com.example.camelkafka.unit;

import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.observability.RequestProtectionFilter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - RequestProtectionFilter")
class RequestProtectionFilterTest {

    private SecurityHardeningProperties properties;
    private RequestProtectionFilter filter;

    @BeforeEach
    void setUp() {
        properties = new SecurityHardeningProperties();
        filter = new RequestProtectionFilter(properties);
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
    @DisplayName("Trusted X-Forwarded-For addresses are used as the client key")
    void usesTrustedForwardedAddress() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        properties.setTrustForwardedFor(true);
        MockHttpServletRequest first = request("/api/v1/events/publish");
        first.setRemoteAddr("192.0.2.1");
        first.addHeader("X-Forwarded-For", "198.51.100.1, 10.0.0.1");
        MockHttpServletRequest second = request("/api/v1/events/publish");
        second.setRemoteAddr("192.0.2.1");
        second.addHeader("X-Forwarded-For", "198.51.100.2, 10.0.0.1");

        assertThat(execute(first).getStatus()).isEqualTo(200);
        assertThat(execute(second).getStatus()).isEqualTo(200);
    }

    @Test
    @DisplayName("Falls back to the remote address when the forwarded header is missing or blank")
    void fallsBackWhenForwardedHeaderIsMissing() throws Exception {
        properties.setMaxRequestsPerMinute(1);
        properties.setTrustForwardedFor(true);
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
            request.setRemoteAddr("10." + (i / 65536) + "." + ((i / 256) % 256) + "." + (i % 256));
            execute(request);
        }

        Map<String, ?> clients = (Map<String, ?>) ReflectionTestUtils.getField(filter, "clients");
        assertThat(clients).isNotNull();
        assertThat(clients).hasSizeLessThanOrEqualTo(RequestProtectionFilter.MAX_TRACKED_CLIENTS);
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
