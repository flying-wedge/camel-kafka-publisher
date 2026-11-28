package com.example.camelkafka.unit;

import com.example.camelkafka.controller.CspNonceModelAdvice;
import com.example.camelkafka.observability.CspNonceFilter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - CspNonceModelAdvice")
class CspNonceModelAdviceTest {

    private final CspNonceModelAdvice advice = new CspNonceModelAdvice();

    @Test
    @DisplayName("Exposes the request nonce to the view model")
    void exposesNonce() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setAttribute(CspNonceFilter.NONCE_ATTRIBUTE, "nonce-value");

        assertThat(advice.cspNonce(request)).isEqualTo("nonce-value");
    }

    @Test
    @DisplayName("Falls back to an empty nonce when the filter did not run")
    void fallsBackWhenMissing() {
        assertThat(advice.cspNonce(new MockHttpServletRequest())).isEmpty();
    }
}
