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

import com.example.camelkafka.controller.SeoController;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that crawler metadata stays correct when the application is mounted
 * under a non-root servlet context path.
 */
@DisplayName("Unit Tests - SEO documents under a context path")
class SeoControllerContextPathTest {

    private final SeoController controller = new SeoController("test-version");

    @Test
    @DisplayName("robots.txt disallows the context-prefixed admin and API paths")
    void robotsUsesContextPath() {
        MockHttpServletRequest request = request("/app/robots.txt", "/app");

        String body = controller.robots(request).getBody();

        assertThat(body)
                .contains("Allow: /app/")
                .contains("Disallow: /app/admin")
                .contains("Disallow: /app/api/")
                .contains("Sitemap: http://localhost/app/sitemap.xml");
    }

    @Test
    @DisplayName("llms.txt uses context-prefixed admin links")
    void llmsUsesContextPath() {
        MockHttpServletRequest request = request("/app/llms.txt", "/app");

        String body = controller.llms(request).getBody();

        assertThat(body)
                .contains("http://localhost/app/")
                .contains("`/app/admin/dashboard`")
                .contains("`/app/api/v1/admin/**`");
    }

    private static MockHttpServletRequest request(String uri, String contextPath) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", uri);
        request.setScheme("http");
        request.setServerName("localhost");
        request.setServerPort(80);
        request.setContextPath(contextPath);
        request.setServletPath(uri.substring(contextPath.length()));
        return request;
    }
}
