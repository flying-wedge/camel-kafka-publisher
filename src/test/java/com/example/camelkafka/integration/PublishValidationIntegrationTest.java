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
import org.springframework.security.test.context.support.WithAnonymousUser;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Negative request-validation tests for the event API.
 */
@LocalKafkaBroker
@SpringBootTest(properties = "app.kafka.default-topic=events.general")
@AutoConfigureMockMvc
@WithMockUser(username = "publisher", roles = "USER")
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - publish request validation")
class PublishValidationIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @WithAnonymousUser
    @DisplayName("Rejects an unauthenticated machine publish before request validation")
    void rejectsUnauthenticatedPublish() throws Exception {
        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER\",\"payload\":{}}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("Rejects a null element in a batch with 400 instead of a server error")
    void rejectsNullBatchElement() throws Exception {
        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[null]"))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Rejects endpoint-option injection in the topic")
    void rejectsTopicInjection() throws Exception {
        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventType":"ORDER","topic":"events.orders?retry=true","payload":{}}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Rejects markup in the event type")
    void rejectsMarkupInEventType() throws Exception {
        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventType":"<script>alert(1)</script>","payload":{}}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Rejects oversized metadata maps")
    void rejectsTooManyMetadataEntries() throws Exception {
        StringBuilder metadata = new StringBuilder("{");
        for (int index = 0; index < 21; index++) {
            if (index > 0) {
                metadata.append(',');
            }
            metadata.append("\"k").append(index).append("\":\"v\"");
        }
        metadata.append('}');

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER\",\"payload\":{},\"metadata\":" + metadata + "}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Rejects a metadata key containing markup")
    void rejectsMarkupInMetadataKey() throws Exception {
        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventType":"ORDER","payload":{},"metadata":{"<img src=x>":"v"}}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Rejects an oversized batch before publishing anything")
    void rejectsOversizedBatch() throws Exception {
        StringBuilder batch = new StringBuilder("[");
        for (int index = 0; index < 101; index++) {
            if (index > 0) {
                batch.append(',');
            }
            batch.append("{\"eventType\":\"ORDER\",\"payload\":{}}");
        }
        batch.append(']');

        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(batch.toString()))
                .andExpect(status().isPayloadTooLarge());
    }
}
