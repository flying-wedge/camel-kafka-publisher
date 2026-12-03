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

import com.example.camelkafka.api.ApiPaths;
import io.swagger.v3.oas.annotations.Hidden;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * Serves the public product landing page.
 *
 * <p>The page is indexable and gives search engines and AI assistants a stable
 * description of the service before they reach the authenticated console. It
 * contains no live operational data and no credentials.</p>
 */
@Controller
@Hidden
public class LandingController {

    /** Thymeleaf view name for the landing page. */
    public static final String VIEW_LANDING = "landing";

    /**
     * Creates the landing page controller.
     */
    public LandingController() {
        // Spring MVC controller.
    }

    /**
     * Renders the public landing page.
     *
     * <p>Canonical, site-root and version attributes are supplied by
     * {@link SeoModelAdvice} for every MVC view.</p>
     *
     * @return Thymeleaf landing view name
     */
    @GetMapping(ApiPaths.HOME)
    public String landingPage() {
        return VIEW_LANDING;
    }
}
