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

import com.example.camelkafka.config.OpenApiConfig;
import com.example.camelkafka.config.OpenApiProperties;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - OpenAPI document configuration")
class OpenApiConfigTest {

    @Test
    @DisplayName("Publishes externalized metadata, server, tags and the basic auth scheme")
    void createsOpenApiDocument() {
        OpenApiProperties properties = new OpenApiProperties();
        properties.setTitle("Test API");
        properties.setDescription("Test description with X-Correlation-ID");
        properties.setServerUrl("https://api.example.test");
        properties.setContactName("Test Contact");
        properties.setContactUrl("https://example.test/contact");
        properties.setLicenseName("Test License");
        properties.setLicenseUrl("https://example.test/license");

        OpenAPI openApi = new OpenApiConfig().camelKafkaOpenApi(properties, "1.0.0-TEST");

        assertThat(openApi.getInfo().getTitle()).isEqualTo("Test API");
        assertThat(openApi.getInfo().getVersion()).isEqualTo("1.0.0-TEST");
        assertThat(openApi.getInfo().getDescription()).contains("X-Correlation-ID");
        assertThat(openApi.getInfo().getContact().getName()).isEqualTo("Test Contact");
        assertThat(openApi.getInfo().getContact().getUrl()).isEqualTo("https://example.test/contact");
        assertThat(openApi.getInfo().getLicense().getName()).isEqualTo("Test License");
        assertThat(openApi.getInfo().getLicense().getUrl()).isEqualTo("https://example.test/license");
        assertThat(openApi.getServers()).hasSize(1);
        assertThat(openApi.getServers().get(0).getUrl()).isEqualTo("https://api.example.test");
        assertThat(openApi.getTags()).extracting("name")
                .containsExactly("Event Publishing", "Admin Metrics", "Observability", "Admin UI");

        SecurityScheme securityScheme = openApi.getComponents().getSecuritySchemes().get("basicAuth");
        assertThat(securityScheme).isNotNull();
        assertThat(securityScheme.getType()).isEqualTo(SecurityScheme.Type.HTTP);
        assertThat(securityScheme.getScheme()).isEqualTo("basic");
    }
}
