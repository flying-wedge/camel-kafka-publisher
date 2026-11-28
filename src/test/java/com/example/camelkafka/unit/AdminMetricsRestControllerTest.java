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

import com.example.camelkafka.controller.AdminMetricsRestController;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.service.MessageMetricsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class AdminMetricsRestControllerTest {

    private MockMvc mockMvc;

    @Mock
    private MessageMetricsService metricsService;

    @Mock
    private SecurityHardeningProperties hardeningProperties;

    @InjectMocks
    private AdminMetricsRestController controller;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void testGetMetrics() throws Exception {
        DashboardMetrics metrics = new DashboardMetrics();
        metrics.setTotalProcessed(42);
        metrics.setTotalSucceeded(40);
        metrics.setTotalFailed(2);
        metrics.setSuccessRatePercent(95.24);

        when(metricsService.getDashboardMetrics()).thenReturn(metrics);

        mockMvc.perform(get("/api/v1/admin/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalProcessed").value(42))
                .andExpect(jsonPath("$.totalSucceeded").value(40))
                .andExpect(jsonPath("$.totalFailed").value(2))
                .andExpect(jsonPath("$.successRatePercent").value(95.24));
    }

    @Test
    void testResetMetrics() throws Exception {
        when(hardeningProperties.isAllowMetricsReset()).thenReturn(true);

        mockMvc.perform(post("/api/v1/admin/metrics/reset"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCESS"));

        verify(metricsService).resetMetrics();
    }

    @Test
    void testResetMetricsDisabledReturnsForbidden() throws Exception {
        when(hardeningProperties.isAllowMetricsReset()).thenReturn(false);

        mockMvc.perform(post("/api/v1/admin/metrics/reset"))
                .andExpect(status().isForbidden());

        verifyNoInteractions(metricsService);
    }
}
