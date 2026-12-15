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

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.SecurityConfig;
import com.example.camelkafka.controller.AdminDashboardController;
import com.example.camelkafka.controller.AdminMetricsRestController;
import com.example.camelkafka.controller.ObservabilityRestController;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.observability.ObservabilityMetrics;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.security.LoginThrottleFilter;
import com.example.camelkafka.service.MessageMetricsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {
        AdminDashboardController.class,
        AdminMetricsRestController.class,
        ObservabilityRestController.class
}, excludeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE,
        classes = LoginThrottleFilter.class))
@Import(SecurityConfig.class)
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
class AdminSecurityIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private MessageMetricsService metricsService;

    @MockitoBean
    private KafkaCamelConfig kafkaCamelConfig;

    @MockitoBean
    private ObservabilityService observabilityService;

    /** Required by the correlation-id filter in the narrow WebMvc slice. */
    @MockitoBean
    private ObservabilityMetrics observabilityMetrics;

    @BeforeEach
    void setUp() {
        when(metricsService.getDashboardMetrics()).thenReturn(new DashboardMetrics());
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");

        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setApplication("camel-kafka-publisher");
        snapshot.setVersion("1.0.0-TEST");
        snapshot.setCamelStatus("Started");
        when(observabilityService.snapshot()).thenReturn(snapshot);
    }

    @Test
    void unauthenticatedAccessToAdminRedirectsToLogin() throws Exception {
        mockMvc.perform(get("/admin/dashboard").accept(MediaType.TEXT_HTML))
                .andExpect(status().is3xxRedirection());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToAdminForbidden() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToAdminMetricsApiForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToObservabilityApiForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/admin/observability"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToAdminDashboardAllowed() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isOk());
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToAdminMetricsApiAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics"))
                .andExpect(status().isOk())
                .andExpect(header().string("Strict-Transport-Security",
                        "max-age=31536000; includeSubDomains"));
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToObservabilityApiAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/admin/observability"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.application").value("camel-kafka-publisher"))
                .andExpect(jsonPath("$.camelStatus").value("Started"));
    }

    @Test
    void publicObservabilityHealthAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/observability/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }
}
