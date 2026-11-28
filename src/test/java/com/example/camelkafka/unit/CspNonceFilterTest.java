package com.example.camelkafka.unit;

import com.example.camelkafka.observability.CspNonceFilter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - CspNonceFilter")
class CspNonceFilterTest {

    private final CspNonceFilter filter = new CspNonceFilter();

    @Test
    @DisplayName("Publishes a nonce-based policy and exposes the nonce to the view")
    void publishesNoncePolicy() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/admin/dashboard");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        String nonce = (String) request.getAttribute(CspNonceFilter.NONCE_ATTRIBUTE);
        assertThat(nonce).isNotBlank();
        assertThat(response.getHeader(CspNonceFilter.HEADER_NAME))
                .contains("script-src 'self' 'nonce-" + nonce + "'")
                .contains("object-src 'none'")
                .contains("frame-ancestors 'none'");
    }

    @Test
    @DisplayName("Uses a different nonce for every request")
    void generatesUniqueNonces() throws Exception {
        MockHttpServletRequest first = new MockHttpServletRequest("GET", "/admin/dashboard");
        MockHttpServletRequest second = new MockHttpServletRequest("GET", "/admin/dashboard");

        filter.doFilter(first, new MockHttpServletResponse(), new MockFilterChain());
        filter.doFilter(second, new MockHttpServletResponse(), new MockFilterChain());

        assertThat(first.getAttribute(CspNonceFilter.NONCE_ATTRIBUTE))
                .isNotEqualTo(second.getAttribute(CspNonceFilter.NONCE_ATTRIBUTE));
    }
}
