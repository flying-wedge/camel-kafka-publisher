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

package com.example.camelkafka.config;

import com.example.camelkafka.api.ApiSecurity;
import com.example.camelkafka.api.ApiTags;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import io.swagger.v3.oas.models.tags.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * Defines the OpenAPI 3 document served at {@code /v3/api-docs}.
 *
 * <p>Swagger UI is published at {@code /swagger-ui.html}. Metadata, contact
 * details, license and the server URL are externalized in
 * {@link OpenApiProperties}. The document declares the HTTP Basic security
 * scheme used by both the event and admin APIs, plus the logical endpoint
 * groups shown in Swagger UI.</p>
 */
@Configuration
@EnableConfigurationProperties(OpenApiProperties.class)
public class OpenApiConfig {

    /**
     * Creates the OpenAPI configuration.
     */
    public OpenApiConfig() {
        // Configuration is provided through the bean method below.
    }

    /**
     * Creates the OpenAPI document.
     *
     * @param properties externalized document metadata
     * @param version application version injected from the build
     * @return configured OpenAPI document
     */
    @Bean
    public OpenAPI camelKafkaOpenApi(OpenApiProperties properties,
                                     @Value("${app.version}") String version) {
        return new OpenAPI()
                .info(new Info()
                        .title(properties.getTitle())
                        .version(version)
                        .description(properties.getDescription())
                        .contact(new Contact()
                                .name(properties.getContactName())
                                .url(properties.getContactUrl()))
                        .license(new License()
                                .name(properties.getLicenseName())
                                .url(properties.getLicenseUrl())))
                .servers(List.of(new Server()
                        .url(properties.getServerUrl())
                        .description(properties.getTitle())))
                .tags(List.of(
                        new Tag().name(ApiTags.EVENT_PUBLISHING)
                                .description("Publish single events or batches through Camel"),
                        new Tag().name(ApiTags.ADMIN_METRICS)
                                .description("Aggregated message-processing metrics"),
                        new Tag().name(ApiTags.OBSERVABILITY)
                                .description("Runtime snapshots, probes and component health"),
                        new Tag().name(ApiTags.ADMIN_UI)
                                .description("Server-rendered login and dashboard pages")))
                .components(new Components()
                        .addSecuritySchemes(ApiSecurity.SCHEME_BASIC_AUTH, new SecurityScheme()
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("basic")
                                .description("Use the configured admin or publishing user credentials.")));
    }
}
