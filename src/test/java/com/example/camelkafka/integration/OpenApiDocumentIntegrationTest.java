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

import com.example.camelkafka.api.ApiSecurity;
import com.example.camelkafka.api.ApiTags;
import com.example.camelkafka.support.LocalKafkaBroker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Contract test for the generated OpenAPI document.
 *
 * <p>Keeps the public API surface complete while ensuring internal browser,
 * landing and crawler endpoints never leak into Swagger UI.</p>
 */
@LocalKafkaBroker
@SpringBootTest
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - OpenAPI contract")
class OpenApiDocumentIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("Documents every public API path with security and tags")
    void documentsPublicApi() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.openapi").exists())
                .andExpect(jsonPath("$.info.title").isNotEmpty())
                .andExpect(jsonPath("$.components.securitySchemes." + ApiSecurity.SCHEME_BASIC_AUTH + ".type")
                        .value("http"))
                .andExpect(jsonPath("$.paths['/api/v1/events/publish'].post").exists())
                .andExpect(jsonPath("$.paths['/api/v1/events/publish/batch'].post").exists())
                .andExpect(jsonPath("$.paths['/api/v1/admin/metrics'].get").exists())
                .andExpect(jsonPath("$.paths['/api/v1/admin/metrics/reset'].post").exists())
                .andExpect(jsonPath("$.paths['/api/v1/admin/observability'].get").exists())
                .andExpect(jsonPath("$.paths['/api/v1/observability/health'].get").exists())
                .andExpect(jsonPath("$.paths['/api/v1/admin/dlq'].get").exists())
                .andExpect(jsonPath("$.paths['/api/v1/admin/dlq/replay'].post").exists())
                .andExpect(jsonPath("$.tags[*].name", hasItem(ApiTags.EVENT_PUBLISHING)))
                .andExpect(jsonPath("$.tags[*].name", hasItem(ApiTags.ADMIN_METRICS)))
                .andExpect(jsonPath("$.tags[*].name", hasItem(ApiTags.OBSERVABILITY)));
    }

    @Test
    @DisplayName("Publishes the YAML representation of the same document")
    void publishesYamlDocument() throws Exception {
        mockMvc.perform(get("/v3/api-docs.yaml"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("/api/v1/events/publish")))
                .andExpect(content().string(containsString("basicAuth")));
    }

    @Test
    @DisplayName("Hides browser, landing and crawler endpoints from the API document")
    void hidesNonApiEndpoints() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/admin/dashboard']").doesNotExist())
                .andExpect(jsonPath("$.paths['/admin']").doesNotExist())
                .andExpect(jsonPath("$.paths['/admin/api/metrics']").doesNotExist())
                .andExpect(jsonPath("$.paths['/']").doesNotExist())
                .andExpect(jsonPath("$.paths['/robots.txt']").doesNotExist())
                .andExpect(jsonPath("$.paths['/sitemap.xml']").doesNotExist())
                .andExpect(jsonPath("$.paths['/llms.txt']").doesNotExist());
    }
}
