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

package com.example.camelkafka.controller;

import com.example.camelkafka.api.SeoUrls;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ModelAttribute;

/**
 * Adds SEO model attributes to every server-rendered view.
 *
 * <p>Canonical and site-root URLs are derived from the current request, so the
 * templates do not need to know whether the application runs at the root or
 * under a context path.</p>
 */
@ControllerAdvice
public class SeoModelAdvice {

    private final String appVersion;

    /**
     * Creates the SEO model advice.
     *
     * @param appVersion build version rendered in structured data
     */
    public SeoModelAdvice(@Value("${app.version:unknown}") String appVersion) {
        this.appVersion = appVersion;
    }

    /**
     * Exposes canonical, site-root and version attributes to Thymeleaf and
     * marks administrative pages as non-indexable.
     *
     * @param model Thymeleaf model
     * @param request current request
     * @param response current response
     */
    @ModelAttribute
    public void addSeoAttributes(Model model, HttpServletRequest request, HttpServletResponse response) {
        model.addAttribute(SeoUrls.MODEL_CANONICAL_URL, SeoUrls.canonical(request));
        model.addAttribute(SeoUrls.MODEL_SITE_URL, SeoUrls.baseUrl(request));
        model.addAttribute(SeoUrls.MODEL_APP_VERSION, appVersion);

        String adminPath = request.getContextPath() + "/admin";
        if (request.getRequestURI().startsWith(adminPath)) {
            response.setHeader("X-Robots-Tag", "noindex, nofollow, noarchive");
        }
    }
}
