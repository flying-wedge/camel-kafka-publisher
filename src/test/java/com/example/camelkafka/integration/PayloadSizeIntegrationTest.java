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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies that oversized request bodies are rejected at the HTTP edge with
 * 413 rather than falling through to a 400 validation error.
 */
@LocalKafkaBroker
@SpringBootTest(properties = "app.security.hardening.max-request-bytes=2048")
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - request payload limits")
class PayloadSizeIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("Rejects an oversized JSON publish body with 413")
    void rejectsOversizedJson() throws Exception {
        String payload = "x".repeat(4096);

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER\",\"payload\":\"" + payload + "\"}"))
                .andExpect(status().isPayloadTooLarge());
    }

    @Test
    @DisplayName("Rejects an oversized form-encoded login POST with 413")
    void rejectsOversizedForm() throws Exception {
        String password = "x".repeat(4096);

        mockMvc.perform(post("/login")
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .content("username=admin&password=" + password))
                .andExpect(status().isPayloadTooLarge());
    }
}
