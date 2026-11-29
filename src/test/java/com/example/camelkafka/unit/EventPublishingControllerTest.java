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

import com.example.camelkafka.controller.EventPublishingController;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.EventPublisherService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class EventPublishingControllerTest {

    private MockMvc mockMvc;

    @Mock
    private EventPublisherService publisherService;

    private PublishingProperties publishingProperties;

    private EventPublishingController controller;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        // PublishingProperties is a plain configuration POJO: use the real
        // object instead of a mock so batch-limit behaviour is exercised.
        publishingProperties = new PublishingProperties();
        publishingProperties.setMaxBatchSize(100);
        controller = new EventPublishingController(publisherService, publishingProperties);
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void testPublishEventSuccess() throws Exception {
        PublishResponse mockResponse = PublishResponse.success("cid-123", "orders", "NEW_ORDER", 25L);
        when(publisherService.publishEvent(any(PublishRequest.class))).thenReturn(mockResponse);

        PublishRequest request = new PublishRequest("NEW_ORDER", "orders", "key-1", Map.of("id", 101));

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCESS"))
                .andExpect(jsonPath("$.correlationId").value("cid-123"))
                .andExpect(jsonPath("$.topic").value("orders"));
    }

    @Test
    void testPublishEventFailureReturnsServiceUnavailable() throws Exception {
        PublishResponse failResp = PublishResponse.failure("cid-456", "orders", "NEW_ORDER", "Broker connection failed", 100L);
        when(publisherService.publishEvent(any(PublishRequest.class))).thenReturn(failResp);

        PublishRequest request = new PublishRequest("NEW_ORDER", "orders", "key-2", Map.of("id", 102));

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.message").value("Broker connection failed"));
    }

    @Test
    void testPublishBatchSuccess() throws Exception {
        List<PublishResponse> batchResponses = List.of(
                PublishResponse.success("cid-1", "topicA", "TYPE_A", 10L),
                PublishResponse.success("cid-2", "topicB", "TYPE_B", 12L)
        );
        when(publisherService.publishBatch(any())).thenReturn(batchResponses);

        List<PublishRequest> requests = List.of(
                new PublishRequest("TYPE_A", "topicA", "k1", "data1"),
                new PublishRequest("TYPE_B", "topicB", "k2", "data2")
        );

        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(requests)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].correlationId").value("cid-1"))
                .andExpect(jsonPath("$[1].correlationId").value("cid-2"));
    }

    @Test
    void testPublishBatchRejectsOversizedRequest() throws Exception {
        publishingProperties.setMaxBatchSize(1);
        List<PublishRequest> requests = List.of(
                new PublishRequest("TYPE_A", "topicA", "k1", "data1"),
                new PublishRequest("TYPE_B", "topicB", "k2", "data2"));

        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(requests)))
                .andExpect(status().isPayloadTooLarge());
    }

    @Test
    void testPublishBatchRejectsInvalidElement() throws Exception {
        List<PublishRequest> requests = List.of(
                new PublishRequest("TYPE_A", "topicA", "k1", "data1"),
                new PublishRequest("", "topicB", "k2", "data2"));

        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(requests)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void testPublishBatchEmptyReturnsEmptyList() throws Exception {
        when(publisherService.publishBatch(any())).thenReturn(List.of());

        mockMvc.perform(post("/api/v1/events/publish/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[]"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void testPublishValidationFailureWhenEventTypeMissing() throws Exception {
        PublishRequest badRequest = new PublishRequest("", "topicA", "k1", Map.of("k", "v"));

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(badRequest)))
                .andExpect(status().isBadRequest());
    }
}
