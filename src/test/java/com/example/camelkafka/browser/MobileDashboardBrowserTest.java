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

package com.example.camelkafka.browser;

import com.example.camelkafka.support.LocalKafkaBroker;
import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import com.microsoft.playwright.Request;
import com.microsoft.playwright.Route;
import com.microsoft.playwright.options.BoundingBox;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Mobile viewport functional tests for the public landing page, login page,
 * admin dashboard, publisher and logout flow.
 *
 * <p>Tagged {@code browser} and excluded from the default build. CI installs
 * Chromium and runs it with {@code -DexcludedGroups= -Dgroups=browser}.</p>
 */
@Tag("browser")
@LocalKafkaBroker
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "management.server.port=",
        "app.kafka.default-topic=events.general",
        "app.ui.refresh-interval-ms=500"
})
@Timeout(value = 180, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Browser Test - mobile admin dashboard")
class MobileDashboardBrowserTest {

    private static final String IPHONE_USER_AGENT =
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
                    + "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1";

    @LocalServerPort
    private int port;

    @Test
    @DisplayName("Landing, login and dashboard fit a phone viewport without horizontal overflow")
    void dashboardWorksOnAPhoneViewport() {
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright)) {
            Browser.NewContextOptions phone = new Browser.NewContextOptions()
                    .setViewportSize(390, 844)
                    .setDeviceScaleFactor(3)
                    .setIsMobile(true)
                    .setHasTouch(true)
                    .setUserAgent(IPHONE_USER_AGENT);

            try (BrowserContext context = browser.newContext(phone)) {
                Page page = context.newPage();
                List<String> errors = BrowserTestSupport.collectErrors(page);

                String baseUrl = "http://localhost:" + port;
                page.navigate(baseUrl + "/");
                page.locator("#hero-title").waitFor();
                assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                        .as("landing page has no horizontal overflow").isTrue();
                assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                        .as("landing page accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);
                assertThat(page.locator("a[href='/login']").first().isVisible()).isTrue();

                page.navigate(baseUrl + "/login");
                assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                        .as("login page accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);
                page.fill("#username", "admin");
                page.fill("#password", "admin123");
                page.click("button[type=submit]");
                page.waitForURL("**/admin/dashboard");
                page.locator("#kpiTotalProcessed").waitFor();
                page.locator("#eventsByTypeChart").waitFor();
                assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                        .as("dashboard accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);

                assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                        .as("dashboard has no horizontal overflow").isTrue();
                assertThat(headerDirection(page)).isEqualTo("column");
                assertThat(BrowserTestSupport.columnCount(page, ".kpi-grid")).isEqualTo(1);
                assertThat(page.locator("#refreshBtn").isVisible()).isTrue();
                assertThat(page.locator("#autoRefreshCheckbox").isVisible()).isTrue();
                assertThat(page.locator("#publishForm").isVisible()).isTrue();
                assertThat(page.locator("#btnPublish").isVisible()).isTrue();
                assertThat(page.locator("#eventsByTypeChart").isVisible()).isTrue();
                assertThat(page.locator("#eventsByTopicChart").isVisible()).isTrue();

                BoundingBox refreshButton = page.locator("#refreshBtn").boundingBox();
                assertThat(refreshButton).isNotNull();
                assertThat(refreshButton.height).as("mobile touch target height")
                        .isGreaterThanOrEqualTo(40.0);

                assertThat(activityTableScrolls(page))
                        .as("activity table scrolls horizontally instead of widening the page")
                        .isTrue();

                page.click(".template-pill[data-template='PAYMENT_PROCESSED']");
                assertThat(page.inputValue("#pubEventType")).isEqualTo("PAYMENT_PROCESSED");
                assertThat(page.inputValue("#pubTopic")).isEqualTo("events.payments");

                page.fill("#pubPayload", "{not-valid-json");
                page.click("#btnPublish");
                page.locator("#publishAlert.alert-error").waitFor();
                assertThat(page.locator("#publishAlert").textContent()).contains("Invalid JSON");

                BrowserTestSupport.assertCleanBrowserErrors(errors);
            }

            try (BrowserContext small = browser.newContext(new Browser.NewContextOptions()
                    .setViewportSize(320, 568)
                    .setDeviceScaleFactor(2)
                    .setIsMobile(true)
                    .setHasTouch(true)
                    .setUserAgent(IPHONE_USER_AGENT))) {
                Page page = small.newPage();
                page.navigate("http://localhost:" + port + "/login");
                page.locator("#username").waitFor();

                assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                        .as("login page fits a 320px viewport").isTrue();
                assertThat(page.locator(".login-card").boundingBox().width)
                        .as("login card never exceeds the viewport")
                        .isLessThanOrEqualTo(320.0);
                assertThat(page.locator("#username").isVisible()).isTrue();
                assertThat(page.locator("#password").isVisible()).isTrue();
                assertThat(page.locator("button[type=submit]").isVisible()).isTrue();
                assertThat(inputFontSize(page, "#username"))
                        .as("mobile inputs use at least 16px to avoid iOS zoom")
                        .isGreaterThanOrEqualTo(16.0);
            }
        }
    }

    @Test
    @DisplayName("Mobile publisher sends CSRF token, shows success and logs out cleanly")
    void mobilePublisherAndLogoutJourneyWorks() {
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright);
             BrowserContext context = browser.newContext(new Browser.NewContextOptions()
                     .setViewportSize(390, 844)
                     .setDeviceScaleFactor(3)
                     .setIsMobile(true)
                     .setHasTouch(true)
                     .setUserAgent(IPHONE_USER_AGENT))) {
            Page page = context.newPage();
            List<String> errors = BrowserTestSupport.collectErrors(page);
            String baseUrl = "http://localhost:" + port;

            BrowserTestSupport.login(page, baseUrl, "admin", "admin123");
            page.waitForURL("**/admin/dashboard");
            BrowserTestSupport.waitForDashboardRefresh(page);
            page.uncheck("#autoRefreshCheckbox");

            AtomicReference<String> publishMethod = new AtomicReference<>();
            AtomicReference<String> publishCsrfHeader = new AtomicReference<>();
            AtomicReference<String> publishBody = new AtomicReference<>();
            page.route("**/admin/api/publish", route -> {
                Request request = route.request();
                publishMethod.set(request.method());
                publishCsrfHeader.set(request.headers().entrySet().stream()
                        .filter(entry -> entry.getKey().equalsIgnoreCase("X-CSRF-TOKEN"))
                        .map(java.util.Map.Entry::getValue)
                        .findFirst().orElse(null));
                publishBody.set(request.postData());
                route.fulfill(new Route.FulfillOptions()
                        .setStatus(200)
                        .setContentType("application/json")
                        .setBody("{\"status\":\"SUCCESS\",\"topic\":\"events.payments\",\"durationMs\":9,"
                                + "\"correlationId\":\"mobile-browser-correlation\",\"duplicate\":false}"));
            });

            page.click(".template-pill[data-template='PAYMENT_PROCESSED']");
            assertThat(page.inputValue("#pubEventType")).isEqualTo("PAYMENT_PROCESSED");
            assertThat(page.inputValue("#pubTopic")).isEqualTo("events.payments");
            assertThat(page.inputValue("#pubKey")).isNotBlank();

            page.click("#btnPublish");
            page.locator("#publishAlert.alert-success").waitFor();
            assertThat(page.locator("#publishAlert").textContent())
                    .contains("Success!", "events.payments", "mobile-browser-correlation");
            page.waitForFunction("() => !document.getElementById('btnPublish').disabled"
                    + " && document.getElementById('btnPublishLabel').textContent"
                    + " === 'Publish via Camel to Kafka'");
            assertThat(page.locator("#btnPublish").isEnabled()).isTrue();
            assertThat(page.locator("#btnPublishLabel").textContent())
                    .isEqualTo("Publish via Camel to Kafka");

            String csrfToken = page.locator("meta[name=_csrf]").getAttribute("content");
            assertThat(publishMethod.get()).isEqualTo("POST");
            assertThat(publishCsrfHeader.get()).isNotBlank().isEqualTo(csrfToken);
            assertThat(publishBody.get())
                    .contains("\"eventType\":\"PAYMENT_PROCESSED\"")
                    .contains("\"topic\":\"events.payments\"")
                    .contains("\"source\":\"admin-ui-console\"")
                    .contains("\"paymentId\"");

            assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                    .as("mobile dashboard remains overflow-free after publishing").isTrue();
            BoundingBox publishButton = page.locator("#btnPublish").boundingBox();
            assertThat(publishButton).isNotNull();
            assertThat(publishButton.height).as("mobile publish touch target height")
                    .isGreaterThanOrEqualTo(40.0);

            page.click("header form[action='/logout'] button");
            page.waitForURL("**/login?logout=true");
            assertThat(page.locator(".alert-success").isVisible()).isTrue();
            assertThat(page.locator(".alert-success").textContent()).contains("securely signed out");
            assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                    .as("mobile logout confirmation fits the viewport").isTrue();
            assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                    .as("logout confirmation accessibility structure").isTrue();
            BrowserTestSupport.assertCleanBrowserErrors(errors);
        }
    }

    private static String headerDirection(Page page) {
        return BrowserTestSupport.computedStyle(page, "header", "flexDirection");
    }

    private static boolean activityTableScrolls(Page page) {
        return Boolean.TRUE.equals(page.evaluate(
                "() => { const el = document.querySelector('.table-card .table-responsive');"
                        + " return el.scrollWidth > el.clientWidth; }"));
    }

    private static double inputFontSize(Page page, String selector) {
        String size = (String) page.evaluate(
                "selector => getComputedStyle(document.querySelector(selector)).fontSize", selector);
        return Double.parseDouble(size.replace("px", ""));
    }
}
