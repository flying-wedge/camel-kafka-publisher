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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Desktop browser-level tests for the public landing page, login, CSRF,
 * XSS-safe dashboard rendering and the CSP.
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
        // Faster than the default 3 s poll so the test observes a real refresh
        // instead of asserting against a page that never re-fetches.
        "app.ui.refresh-interval-ms=500"
})
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Browser Test - desktop admin dashboard")
class DashboardBrowserTest {

    @LocalServerPort
    private int port;

    @Test
    @DisplayName("Logs in, renders charts and produces no CSP or JavaScript errors")
    void dashboardWorksInARealBrowser() {
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright)) {
            Page page = browser.newPage();
            List<String> errors = BrowserTestSupport.collectErrors(page);
            AtomicInteger metricsFetches = new AtomicInteger();
            page.onRequest(request -> {
                if (request.url().endsWith("/admin/api/metrics")) {
                    metricsFetches.incrementAndGet();
                }
            });

            String baseUrl = "http://localhost:" + port;
            BrowserTestSupport.login(page, baseUrl, "admin", "admin123");
            page.waitForURL("**/admin/dashboard");

            assertThat(page.title()).contains("Admin Dashboard");
            assertThat(page.locator("#kpiTotalProcessed").isVisible()).isTrue();
            assertThat(page.locator("#eventsByTypeChart").isVisible()).isTrue();
            assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                    .as("dashboard accessibility structure").isTrue();
            AxeTestSupport.assertNoSeriousViolations(page);

            // Wait for two successive metrics polls from the dashboard's own
            // timer. Each wait is bounded, so a broken refresh fails fast
            // instead of letting the "no console errors" assertion pass
            // vacuously before the first poll has even started.
            Page.WaitForResponseOptions options = new Page.WaitForResponseOptions().setTimeout(10_000);
            page.waitForResponse("**/admin/api/metrics", options, () -> {
                // The response itself is the refresh signal; the counter below asserts it.
            });
            page.waitForResponse("**/admin/api/metrics", options, () -> {
                // Second poll from the dashboard timer.
            });

            assertThat(metricsFetches.get()).as("observed dashboard metrics refreshes")
                    .isGreaterThanOrEqualTo(2);
            BrowserTestSupport.assertCleanBrowserErrors(errors);
        }
    }

    @Test
    @DisplayName("Desktop landing, invalid login, valid login, layout and logout work end to end")
    void desktopLandingLoginAndLogoutJourneyWorks() {
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright);
             BrowserContext context = browser.newContext(new Browser.NewContextOptions()
                     .setViewportSize(1440, 900))) {
            Page page = context.newPage();
            List<String> errors = BrowserTestSupport.collectErrors(page);
            String baseUrl = "http://localhost:" + port;

            page.navigate(baseUrl + "/");
            page.locator("#hero-title").waitFor();
            assertThat(page.title()).contains("Apache Camel Kafka Middleware");
            assertThat(page.locator(".feature-card").count()).isEqualTo(4);
            assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                    .as("landing page accessibility structure").isTrue();
            assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                    .as("desktop landing page has no horizontal overflow").isTrue();
            assertThat(BrowserTestSupport.columnCount(page, ".hero")).isEqualTo(2);
            assertThat(BrowserTestSupport.columnCount(page, ".flow")).isEqualTo(4);
            AxeTestSupport.assertNoSeriousViolations(page);

            page.click(".hero-actions a[href='/login']");
            page.waitForURL("**/login");
            assertThat(page.title()).isEqualTo("Admin Login - Camel Kafka Middleware");
            assertThat(BrowserTestSupport.hasAccessibleStructure(page))
                    .as("login page accessibility structure").isTrue();
            assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                    .as("desktop login page has no horizontal overflow").isTrue();
            assertThat(page.locator("#username").getAttribute("autocomplete")).isEqualTo("username");
            assertThat(page.locator("#password").getAttribute("type")).isEqualTo("password");
            AxeTestSupport.assertNoSeriousViolations(page);

            page.fill("#username", "admin");
            page.fill("#password", "wrong-password");
            page.click("button[type=submit]");
            page.waitForURL("**/login?error=true");
            page.locator("#loginError").waitFor();
            assertThat(page.locator("#loginError").textContent())
                    .contains("Invalid admin credentials");
            page.waitForFunction(
                    "() => document.activeElement && document.activeElement.id === 'loginError'");

            page.fill("#username", "admin");
            page.fill("#password", "admin123");
            page.click("button[type=submit]");
            page.waitForURL("**/admin/dashboard");
            BrowserTestSupport.waitForDashboardRefresh(page);

            assertThat(page.title()).contains("Admin Dashboard");
            assertThat(page.locator(".user-tag strong").textContent()).isEqualTo("admin");
            assertThat(page.locator("meta[name=_csrf]").getAttribute("content")).isNotBlank();
            assertThat(page.locator("meta[name=_csrf_header]").getAttribute("content"))
                    .isEqualTo("X-CSRF-TOKEN");
            assertThat(BrowserTestSupport.computedStyle(page, "header", "flexDirection"))
                    .as("desktop header row layout").isEqualTo("row");
            assertThat(BrowserTestSupport.columnCount(page, ".kpi-grid"))
                    .as("desktop KPI grid columns").isEqualTo(4);
            assertThat(BrowserTestSupport.columnCount(page, ".charts-grid"))
                    .as("desktop chart grid columns").isEqualTo(2);
            assertThat(BrowserTestSupport.columnCount(page, ".workspace-grid"))
                    .as("desktop workspace columns").isEqualTo(2);
            assertThat(BrowserTestSupport.noHorizontalOverflow(page))
                    .as("desktop dashboard has no horizontal overflow").isTrue();
            AxeTestSupport.assertNoSeriousViolations(page);

            page.click("header form[action='/logout'] button");
            page.waitForURL("**/login?logout=true");
            assertThat(page.locator(".alert-success").isVisible()).isTrue();
            assertThat(page.locator(".alert-success").textContent()).contains("securely signed out");

            page.navigate(baseUrl + "/admin/dashboard");
            assertThat(page.url()).endsWith("/login");
            assertThat(page.locator("#username").isVisible()).isTrue();
            BrowserTestSupport.assertCleanBrowserErrors(errors);
        }
    }

    @Test
    @DisplayName("Publisher sends CSRF token and untrusted API values render as text only")
    void publisherSendsCsrfAndRendersUntrustedValuesAsText() {
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright);
             BrowserContext context = browser.newContext(new Browser.NewContextOptions()
                     .setViewportSize(1440, 900))) {
            Page page = context.newPage();
            List<String> errors = BrowserTestSupport.collectErrors(page);
            String baseUrl = "http://localhost:" + port;
            BrowserTestSupport.login(page, baseUrl, "admin", "admin123");
            page.waitForURL("**/admin/dashboard");
            BrowserTestSupport.waitForDashboardRefresh(page);

            // Stop background polling so the publish-triggered refresh is the
            // single deterministic request observed by the route assertions.
            page.uncheck("#autoRefreshCheckbox");

            String marker = "<img src=x onerror=window.__xss=true>";
            String scriptCorrelation = "<script>window.__xss=true</script>";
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
                        .setBody("{\"status\":\"SUCCESS\",\"topic\":\"events.payments\",\"durationMs\":12,"
                                + "\"correlationId\":\"browser-test-correlation\",\"duplicate\":false}"));
            });
            page.route("**/admin/api/metrics", route -> route.fulfill(new Route.FulfillOptions()
                    .setStatus(200)
                    .setContentType("application/json")
                    .setBody("{"
                            + "\"totalProcessed\":1,\"throughputPerSecond\":0.1,"
                            + "\"totalSucceeded\":1,\"successRatePercent\":100.0,"
                            + "\"totalFailed\":0,\"failureRatePercent\":0.0,"
                            + "\"averageLatencyMs\":4.0,\"minLatencyMs\":4,"
                            + "\"p95LatencyMs\":4,\"maxLatencyMs\":4,"
                            + "\"eventsByType\":{\"" + marker + "\":1},"
                            + "\"eventsByTopic\":{\"events.payments\":1},"
                            + "\"recentMessages\":[{\"timestamp\":\"2026-12-14T00:00:00Z\","
                            + "\"status\":\"SUCCESS\",\"eventType\":\"" + marker + "\","
                            + "\"topic\":\"events.payments\","
                            + "\"partitionKey\":\"<svg/onload=window.__xss=true>\","
                            + "\"durationMs\":4,\"correlationId\":\"" + scriptCorrelation + "\"}]"
                            + "}")));

            page.click(".template-pill[data-template='PAYMENT_PROCESSED']");
            assertThat(page.inputValue("#pubEventType")).isEqualTo("PAYMENT_PROCESSED");
            assertThat(page.inputValue("#pubTopic")).isEqualTo("events.payments");

            page.waitForResponse("**/admin/api/metrics", () -> page.click("#btnPublish"));
            page.locator("#publishAlert.alert-success").waitFor();
            assertThat(page.locator("#publishAlert").textContent())
                    .contains("Success!", "events.payments", "browser-test-correlation");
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

            page.waitForFunction("() => document.getElementById('messageTableBody')"
                    + ".textContent.includes('" + marker + "')");
            assertThat(page.evaluate("() => window.__xss === true")).isEqualTo(false);
            assertThat(page.locator("#messageTableBody img, #messageTableBody script, #messageTableBody svg")
                    .count()).isZero();
            assertThat(page.locator("#messageTableBody").textContent())
                    .contains(marker, scriptCorrelation);
            assertThat(page.locator("#eventsByTypeSummary").textContent()).contains(marker);
            assertThat(page.locator("#logCountBadge").textContent()).isEqualTo("1 events");
            BrowserTestSupport.assertCleanBrowserErrors(errors);
        }
    }
}
