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

import com.example.camelkafka.observability.CspNonceFilter;
import com.example.camelkafka.support.LocalKafkaBroker;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestBuilders.formLogin;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestBuilders.logout;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.authenticated;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.unauthenticated;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Exercises the server-rendered login page and the form-login flow end to end.
 */
@LocalKafkaBroker
@SpringBootTest
@AutoConfigureMockMvc
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - Login UI")
class LoginUiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("Renders a secure login form with CSRF protection and no inline handlers")
    void rendersLoginPage() throws Exception {
        MvcResult result = mockMvc.perform(get("/login"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Frame-Options", "DENY"))
                .andExpect(header().string("Strict-Transport-Security",
                        "max-age=31536000; includeSubDomains"))
                .andExpect(header().string("Referrer-Policy", "no-referrer"))
                .andExpect(header().string("Permissions-Policy",
                        "camera=(), microphone=(), geolocation=(), payment=()"))
                .andExpect(header().string("Cross-Origin-Opener-Policy", "same-origin"))
                .andExpect(header().string("Cross-Origin-Embedder-Policy", "require-corp"))
                .andExpect(header().string("Cross-Origin-Resource-Policy", "same-origin"))
                .andExpect(header().exists(CspNonceFilter.HEADER_NAME))
                .andReturn();

        String html = result.getResponse().getContentAsString();
        Document document = Jsoup.parse(html);

        assertThat(document.title()).isEqualTo("Admin Login - Camel Kafka Middleware");
        assertThat(document.selectFirst("h1").text()).isEqualTo("Admin Portal");
        assertThat(document.selectFirst("meta[name=color-scheme]").attr("content"))
                .isEqualTo("dark");
        assertThat(document.selectFirst(".brand-mark").text()).isEqualTo("CK");
        assertThat(document.selectFirst("meta[name=viewport]").attr("content"))
                .contains("width=device-width");
        assertThat(document.selectFirst("meta[name=description]").attr("content"))
                .contains("Sign in to the Apache Camel Kafka Middleware admin console");
        assertThat(document.selectFirst("meta[name=robots]").attr("content"))
                .contains("index, follow");
        assertThat(document.selectFirst("link[rel=canonical]").attr("href"))
                .endsWith("/login");
        assertThat(document.selectFirst("meta[property=og:title]")).isNotNull();
        assertThat(document.selectFirst("link[rel=manifest]").attr("href"))
                .isEqualTo("/site.webmanifest");
        assertThat(document.selectFirst("script[type=application/ld+json]")).isNotNull();
        assertThat(document.selectFirst("form[action='/login']")).isNotNull();
        assertThat(document.selectFirst("input[name=username]")).isNotNull();
        assertThat(document.selectFirst("input[name=password]")).isNotNull();
        assertThat(document.selectFirst("input[name=password]").attr("type")).isEqualTo("password");
        assertThat(document.selectFirst("input[name=_csrf]")).isNotNull();
        assertThat(document.selectFirst("button[type=submit]").text()).contains("Sign In");
        assertThat(html).doesNotContain("cdn.jsdelivr.net");
        assertThat(document.getAllElements().stream()
                .flatMap(element -> element.attributes().asList().stream())
                .map(attribute -> attribute.getKey().toLowerCase(java.util.Locale.ROOT))
                .filter(key -> key.startsWith("on"))
                .toList()).isEmpty();
    }

    @Test
    @DisplayName("Accepts configured credentials and redirects to the dashboard")
    void acceptsValidCredentials() throws Exception {
        mockMvc.perform(formLogin("/login").user("admin").password("admin123"))
                .andExpect(authenticated().withUsername("admin"))
                .andExpect(redirectedUrl("/admin/dashboard"));
    }

    @Test
    @DisplayName("Rejects invalid credentials and stays anonymous")
    void rejectsInvalidCredentials() throws Exception {
        mockMvc.perform(formLogin("/login").user("admin").password("wrong-password"))
                .andExpect(unauthenticated())
                .andExpect(redirectedUrl("/login?error=true"));
    }

    @Test
    @WithMockUser(username = "user", roles = "USER")
    @DisplayName("Prevents a publishing user from opening the admin dashboard")
    void publishingUserCannotOpenDashboard() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Logs out and redirects to the logout confirmation page")
    void logsOut() throws Exception {
        mockMvc.perform(logout("/logout"))
                .andExpect(unauthenticated())
                .andExpect(redirectedUrl("/login?logout=true"));
    }
}
