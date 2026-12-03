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
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Browser-level smoke test for the dashboard, its JavaScript and the CSP.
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
@DisplayName("Browser Test - admin dashboard")
class DashboardBrowserTest {

    @LocalServerPort
    private int port;

    @Test
    @DisplayName("Logs in, renders charts and produces no CSP or JavaScript errors")
    void dashboardWorksInARealBrowser() {
        List<String> errors = new CopyOnWriteArrayList<>();
        AtomicInteger metricsFetches = new AtomicInteger();
        try (Playwright playwright = Playwright.create();
             Browser browser = playwright.chromium().launch(
                     new BrowserType.LaunchOptions().setHeadless(true))) {
            Page page = browser.newPage();
            page.onRequest(request -> {
                if (request.url().endsWith("/admin/api/metrics")) {
                    metricsFetches.incrementAndGet();
                }
            });
            page.onConsoleMessage(message -> {
                if ("error".equals(message.type())) {
                    errors.add(message.text());
                }
            });
            page.onPageError(error -> errors.add(error));

            String baseUrl = "http://localhost:" + port;
            page.navigate(baseUrl + "/login");
            page.fill("#username", "admin");
            page.fill("#password", "admin123");
            page.click("button[type=submit]");
            page.waitForURL("**/admin/dashboard");

            assertThat(page.title()).contains("Admin Dashboard");
            assertThat(page.locator("#kpiTotalProcessed").isVisible()).isTrue();
            assertThat(page.locator("#eventsByTypeChart").isVisible()).isTrue();
            assertThat(hasAccessibleStructure(page)).as("dashboard accessibility structure").isTrue();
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
            assertThat(errors).noneMatch(error -> error.contains("Content Security Policy"));
            assertThat(errors).noneMatch(error -> error.contains("Refused to"));
            assertThat(errors).as("unexpected browser console/page errors").isEmpty();
        }
    }

    private static boolean hasAccessibleStructure(Page page) {
        return Boolean.TRUE.equals(page.evaluate("""
                () => {
                  const h1Count = document.querySelectorAll('h1').length;
                  const controls = Array.from(document.querySelectorAll('input,textarea,select'))
                    .filter(el => el.type !== 'hidden');
                  const controlsLabelled = controls.every(el =>
                    el.labels && el.labels.length > 0 || el.getAttribute('aria-label') || el.getAttribute('aria-labelledby'));
                  const actions = Array.from(document.querySelectorAll('button,a.btn'));
                  const actionsNamed = actions.every(el =>
                    (el.textContent || '').trim().length > 0 || el.getAttribute('aria-label'));
                  const tabIndexSane = Array.from(document.querySelectorAll('[tabindex]'))
                    .every(el => Number(el.getAttribute('tabindex')) <= 0);
                  return h1Count === 1 && controlsLabelled && actionsNamed && tabIndexSane
                    && !!document.querySelector('main');
                }
                """));
    }
}
