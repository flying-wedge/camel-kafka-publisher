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

import com.example.camelkafka.controller.ObservabilityRestController;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - ObservabilityRestController")
class ObservabilityRestControllerTest {

    private MockMvc mockMvc;

    @Mock
    private ObservabilityService observabilityService;

    @InjectMocks
    private ObservabilityRestController controller;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    @DisplayName("Returns the full observability snapshot")
    void returnsSnapshot() throws Exception {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setApplication("camel-kafka-publisher");
        snapshot.setVersion("1.0.0-TEST");
        snapshot.setCamelStatus("Started");
        snapshot.setMessagesProcessed(5);
        snapshot.setHttpRequestsTotal(12);
        when(observabilityService.snapshot()).thenReturn(snapshot);

        mockMvc.perform(get("/api/v1/admin/observability"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.application").value("camel-kafka-publisher"))
                .andExpect(jsonPath("$.version").value("1.0.0-TEST"))
                .andExpect(jsonPath("$.camelStatus").value("Started"))
                .andExpect(jsonPath("$.messagesProcessed").value(5))
                .andExpect(jsonPath("$.httpRequestsTotal").value(12));
    }

    @Test
    @DisplayName("Returns a public health projection")
    void returnsPublicHealth() throws Exception {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setApplication("camel-kafka-publisher");
        snapshot.setVersion("1.0.0-TEST");
        snapshot.setCamelStatus("Started");
        snapshot.setUptimeSeconds(42);
        when(observabilityService.snapshot()).thenReturn(snapshot);

        mockMvc.perform(get("/api/v1/observability/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.application").value("camel-kafka-publisher"))
                .andExpect(jsonPath("$.version").value("1.0.0-TEST"))
                .andExpect(jsonPath("$.uptimeSeconds").value(42));
    }

    @Test
    @DisplayName("Reports degraded public health when Camel is not started")
    void reportsDegradedHealth() throws Exception {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setCamelStatus("Stopped");
        when(observabilityService.snapshot()).thenReturn(snapshot);

        mockMvc.perform(get("/api/v1/observability/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DEGRADED"));
    }
}
