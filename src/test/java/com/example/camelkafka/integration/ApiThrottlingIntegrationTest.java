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

package com.example.camelkafka.integration;

import com.example.camelkafka.support.LocalKafkaBroker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies the machine-API throttle through the real servlet filter chain.
 */
@LocalKafkaBroker
@SpringBootTest(properties = "app.security.hardening.max-requests-per-minute=1")
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - machine API throttling")
class ApiThrottlingIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("Returns 429 with Retry-After once the Basic-authenticated request budget is spent")
    void throttlesBasicAuthenticatedApiRequests() throws Exception {
        String basic = "Basic " + Base64.getEncoder().encodeToString(
                "admin:admin123".getBytes(StandardCharsets.UTF_8));

        mockMvc.perform(get("/api/v1/admin/metrics").header(HttpHeaders.AUTHORIZATION, basic))
                .andExpect(status().isOk());

        // The filter's fixed window is derived from the wall clock. If the
        // two requests straddle a minute boundary the budget resets, so retry
        // a bounded number of times rather than failing at the boundary. A
        // fixed Clock bean would remove the need for the loop entirely.
        MvcResult limited = null;
        for (int attempt = 0; attempt < 4; attempt++) {
            MvcResult result = mockMvc.perform(get("/api/v1/admin/metrics")
                            .header(HttpHeaders.AUTHORIZATION, basic))
                    .andReturn();
            if (result.getResponse().getStatus() == 429) {
                limited = result;
                break;
            }
            assertThat(result.getResponse().getStatus()).isEqualTo(200);
        }

        assertThat(limited).as("rate-limited API response").isNotNull();
        assertThat(limited.getResponse().getHeader("Retry-After")).isNotBlank();
    }
}
