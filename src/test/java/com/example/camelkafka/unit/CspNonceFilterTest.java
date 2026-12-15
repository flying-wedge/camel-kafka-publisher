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
                .contains("frame-ancestors 'none'")
                .doesNotContain("upgrade-insecure-requests");
    }

    @Test
    @DisplayName("Includes upgrade-insecure-requests only when hardening enables it")
    void includesUpgradeInsecureRequestsWhenEnabled() throws Exception {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setCspUpgradeInsecureRequests(true);
        MockHttpServletRequest enabledRequest = new MockHttpServletRequest("GET", "/login");
        MockHttpServletResponse enabledResponse = new MockHttpServletResponse();

        new CspNonceFilter(properties).doFilter(enabledRequest, enabledResponse, new MockFilterChain());

        assertThat(enabledResponse.getHeader(CspNonceFilter.HEADER_NAME))
                .contains("script-src 'self' 'nonce-"
                        + enabledRequest.getAttribute(CspNonceFilter.NONCE_ATTRIBUTE) + "'")
                .contains("upgrade-insecure-requests");

        properties.setCspUpgradeInsecureRequests(false);
        MockHttpServletRequest disabledRequest = new MockHttpServletRequest("GET", "/login");
        MockHttpServletResponse disabledResponse = new MockHttpServletResponse();

        new CspNonceFilter(properties).doFilter(disabledRequest, disabledResponse, new MockFilterChain());

        assertThat(disabledResponse.getHeader(CspNonceFilter.HEADER_NAME))
                .doesNotContain("upgrade-insecure-requests");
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
