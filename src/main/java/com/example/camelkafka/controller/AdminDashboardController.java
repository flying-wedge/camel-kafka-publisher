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
import com.example.camelkafka.api.ApiSecurity;
import com.example.camelkafka.api.ApiTags;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.config.SecurityProperties;
import com.example.camelkafka.service.MessageMetricsService;
import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * Serves the login page and the administrative observability dashboard.
 *
 * <p>The dashboard is server-rendered with an initial metrics snapshot and then
 * refreshed by the browser from the admin REST APIs.</p>
 */
@Controller
@Hidden
@Tag(name = ApiTags.ADMIN_UI, description = "Server-rendered login and dashboard pages")
public class AdminDashboardController {

    /** Thymeleaf model attribute carrying the metrics snapshot. */
    public static final String MODEL_METRICS = "metrics";

    /** Thymeleaf model attribute carrying the display username. */
    public static final String MODEL_USERNAME = "username";

    /** Thymeleaf model attribute carrying the default Kafka topic. */
    public static final String MODEL_DEFAULT_TOPIC = "defaultTopic";

    /** Thymeleaf model attribute carrying the Kafka broker list. */
    public static final String MODEL_KAFKA_BROKERS = "kafkaBrokers";

    /** Thymeleaf model attribute controlling the reset button. */
    public static final String MODEL_ALLOW_METRICS_RESET = "allowMetricsReset";

    /** Thymeleaf model attribute carrying the dashboard refresh interval. */
    public static final String MODEL_REFRESH_INTERVAL_MS = "refreshIntervalMs";

    /** Thymeleaf model attribute controlling the local credential hint. */
    public static final String MODEL_SHOW_CREDENTIAL_HINT = "showCredentialHint";

    /** Login view name. */
    public static final String VIEW_LOGIN = "login";

    /** Dashboard view name. */
    public static final String VIEW_DASHBOARD = "admin/dashboard";

    /** Fallback display name when no authentication is present. */
    public static final String DEFAULT_USERNAME = "Admin";

    private static final Logger LOG = LoggerFactory.getLogger(AdminDashboardController.class);

    private final MessageMetricsService metricsService;
    private final KafkaCamelConfig kafkaCamelConfig;
    private final SecurityHardeningProperties hardeningProperties;
    private final SecurityProperties securityProperties;

    @Value("${app.ui.refresh-interval-ms:3000}")
    private long refreshIntervalMs;

    /**
     * Creates the controller.
     *
     * @param metricsService source of message-processing metrics
     * @param kafkaCamelConfig Kafka configuration displayed in the header
     * @param hardeningProperties request-protection settings
     * @param securityProperties credential hint switch
     */
    public AdminDashboardController(MessageMetricsService metricsService, KafkaCamelConfig kafkaCamelConfig,
                                    SecurityHardeningProperties hardeningProperties,
                                    SecurityProperties securityProperties) {
        this.metricsService = metricsService;
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.hardeningProperties = hardeningProperties;
        this.securityProperties = securityProperties;
    }

    /**
     * Renders the login page.
     *
     * @param model Thymeleaf model
     * @return Thymeleaf login view name
     */
    @Operation(
            summary = "Show the login page",
            description = "Server-rendered form login page used by the administrative dashboard.")
    @ApiResponse(responseCode = "200", description = "HTML login page",
            content = @Content(mediaType = "text/html"))
    @GetMapping(ApiPaths.LOGIN)
    public String loginPage(Model model) {
        model.addAttribute(MODEL_SHOW_CREDENTIAL_HINT, securityProperties.isShowCredentialHint());
        LOG.debug("login_page_rendered credentialHint={}", securityProperties.isShowCredentialHint());
        return VIEW_LOGIN;
    }

    /**
     * Renders the admin dashboard with the current metrics snapshot.
     *
     * @param model Thymeleaf model
     * @param authentication current user, or {@code null} for anonymous access
     * @return Thymeleaf dashboard view name
     */
    @Operation(
            summary = "Show the admin dashboard",
            description = "Server-rendered observability console with KPIs, charts, live publisher, "
                    + "event log and runtime health. Requires ROLE_ADMIN.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponse(responseCode = "200", description = "HTML admin dashboard",
            content = @Content(mediaType = "text/html"))
    @GetMapping({ApiPaths.ADMIN_ROOT, ApiPaths.ADMIN_DASHBOARD})
    public String adminDashboard(Model model, Authentication authentication) {
        String username = authentication != null ? authentication.getName() : DEFAULT_USERNAME;
        model.addAttribute(MODEL_METRICS, metricsService.getDashboardMetrics());
        model.addAttribute(MODEL_USERNAME, username);
        model.addAttribute(MODEL_DEFAULT_TOPIC, kafkaCamelConfig.getDefaultTopic());
        model.addAttribute(MODEL_KAFKA_BROKERS, kafkaCamelConfig.getKafkaBrokers());
        model.addAttribute(MODEL_ALLOW_METRICS_RESET, hardeningProperties.isAllowMetricsReset());
        model.addAttribute(MODEL_REFRESH_INTERVAL_MS, refreshIntervalMs);
        model.addAttribute(MODEL_SHOW_CREDENTIAL_HINT, securityProperties.isShowCredentialHint());

        LOG.debug("admin_dashboard_rendered username={} defaultTopic={} kafkaBrokers={}",
                username, kafkaCamelConfig.getDefaultTopic(), kafkaCamelConfig.getKafkaBrokers());
        return VIEW_DASHBOARD;
    }
}
