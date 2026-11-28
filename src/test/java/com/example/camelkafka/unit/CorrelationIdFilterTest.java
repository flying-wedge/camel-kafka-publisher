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

import com.example.camelkafka.observability.CorrelationIdFilter;
import com.example.camelkafka.observability.ObservabilityMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - CorrelationIdFilter")
class CorrelationIdFilterTest {

    private ObservabilityMetrics metrics;
    private CorrelationIdFilter filter;

    @BeforeEach
    void setUp() {
        metrics = new ObservabilityMetrics(new SimpleMeterRegistry());
        filter = new CorrelationIdFilter(metrics);
        MDC.clear();
    }

    @Test
    @DisplayName("Reuses a safe incoming correlation id and records the request")
    void reusesIncomingCorrelationId() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/admin/observability");
        request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, "client-correlation-1");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertThat(response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER))
                .isEqualTo("client-correlation-1");
        assertThat(MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID)).isNull();
        assertThat(metrics.totalRequests()).isEqualTo(1L);
    }

    @Test
    @DisplayName("Generates a correlation id when the header is blank or unsafe")
    void generatesCorrelationId() throws Exception {
        for (String unsafe : new String[]{null, "   ", "line\r\nbreak",
                "x".repeat(200)}) {
            MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
            if (unsafe != null) {
                request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, unsafe);
            }
            MockHttpServletResponse response = new MockHttpServletResponse();

            filter.doFilter(request, response, new MockFilterChain());

            assertThat(response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER))
                    .isNotBlank()
                    .isNotEqualTo(unsafe);
        }

        assertThat(metrics.totalRequests()).isEqualTo(4L);
    }

    @Test
    @DisplayName("Records a 500 and propagates downstream failures")
    void propagatesDownstreamFailure() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/failure");
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain failingChain = new MockFilterChain(new HttpServlet() {
            @Override
            protected void service(HttpServletRequest req, HttpServletResponse resp) throws ServletException {
                throw new ServletException("downstream boom");
            }
        });

        assertThatThrownBy(() -> filter.doFilter(request, response, failingChain))
                .isInstanceOf(ServletException.class)
                .hasMessageContaining("downstream boom");
        assertThat(metrics.totalErrors()).isEqualTo(1L);
        assertThat(MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID)).isNull();
    }
}
