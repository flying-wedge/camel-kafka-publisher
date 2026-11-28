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
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies that the dashboard hides operational controls that are disabled by
 * configuration.
 */
@LocalKafkaBroker
@SpringBootTest(properties = "app.security.hardening.allow-metrics-reset=false")
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - Admin dashboard UI with reset disabled")
class AdminUiMetricsResetDisabledTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Hides the reset button but keeps the refresh control")
    void hidesResetButton() throws Exception {
        MvcResult result = mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isOk())
                .andReturn();

        Document document = Jsoup.parse(result.getResponse().getContentAsString());

        assertThat(document.getElementById("resetBtn")).isNull();
        assertThat(document.getElementById("refreshBtn")).isNotNull();
        assertThat(document.getElementById("publishForm")).isNotNull();
    }

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Refuses a CSRF-protected reset even through the real machine-API filter chain")
    void rejectsResetThroughSecurityChain() throws Exception {
        mockMvc.perform(post("/api/v1/admin/metrics/reset").with(csrf()))
                .andExpect(status().isForbidden());
    }
}
