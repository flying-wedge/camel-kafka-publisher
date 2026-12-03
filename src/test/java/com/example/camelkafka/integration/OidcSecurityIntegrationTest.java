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
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Exercises the optional OIDC/JWT resource-server branch of the API security
 * chain without contacting a real identity provider.
 */
@LocalKafkaBroker
@SpringBootTest(properties = {
        "app.security.oidc.enabled=true",
        "app.security.oidc.issuer-uri=https://issuer.test",
        "app.security.oidc.audiences=camel-api",
        "app.security.oidc.authorities-claim=roles",
        "app.security.oidc.authority-prefix=ROLE_"
})
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - OIDC resource server")
class OidcSecurityIntegrationTest {

    private static final String VALID_TOKEN = "valid-service-token";

    @TestConfiguration(proxyBeanMethods = false)
    static class StubJwtDecoderConfiguration {

        @Bean
        JwtDecoder jwtDecoder() {
            return token -> {
                if (VALID_TOKEN.equals(token)) {
                    return Jwt.withTokenValue(token)
                            .header("alg", "none")
                            .claim("sub", "automation")
                            .claim("roles", List.of("ADMIN"))
                            .build();
                }
                throw new BadJwtException("unrecognised bearer token");
            };
        }
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    @Qualifier("apiSecurityFilterChain")
    private SecurityFilterChain apiSecurityFilterChain;

    @Test
    @DisplayName("Builds a bearer-token chain that rejects missing and garbage credentials")
    void rejectsMissingAndInvalidBearerTokens() throws Exception {
        assertThat(apiSecurityFilterChain).isNotNull();
        assertThat(apiSecurityFilterChain.getFilters())
                .anyMatch(filter -> filter.getClass().getSimpleName().contains("BearerTokenAuthentication"));

        mockMvc.perform(post("/api/v1/events/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER\",\"payload\":{}}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/events/publish")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer garbage-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER\",\"payload\":{}}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("Disables static Basic credentials on the machine API when OIDC is enabled")
    void doesNotAcceptBasicCredentials() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics")
                        .header(HttpHeaders.AUTHORIZATION, "Basic YWRtaW46YWRtaW4xMjM="))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("Maps the configured authorities claim onto Spring Security roles")
    void acceptsJwtWithConfiguredAdminAuthority() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + VALID_TOKEN))
                .andExpect(status().isOk());
    }
}
