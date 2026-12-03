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
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import com.microsoft.playwright.options.BoundingBox;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Mobile viewport functional test for the public landing page, login page and
 * admin dashboard.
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
        List<String> errors = new CopyOnWriteArrayList<>();
        try (Playwright playwright = Playwright.create();
             Browser browser = playwright.chromium().launch(
                     new BrowserType.LaunchOptions().setHeadless(true))) {
            Browser.NewContextOptions phone = new Browser.NewContextOptions()
                    .setViewportSize(390, 844)
                    .setDeviceScaleFactor(3)
                    .setIsMobile(true)
                    .setHasTouch(true)
                    .setUserAgent(IPHONE_USER_AGENT);

            try (BrowserContext context = browser.newContext(phone)) {
                Page page = context.newPage();
                page.onConsoleMessage(message -> {
                    if ("error".equals(message.type())) {
                        errors.add(message.text());
                    }
                });
                page.onPageError(errors::add);

                String baseUrl = "http://localhost:" + port;
                page.navigate(baseUrl + "/");
                page.locator("#hero-title").waitFor();
                assertThat(noHorizontalOverflow(page)).as("landing page has no horizontal overflow").isTrue();
                assertThat(hasAccessibleStructure(page)).as("landing page accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);
                assertThat(page.locator("a[href='/login']").first().isVisible()).isTrue();

                page.navigate(baseUrl + "/login");
                assertThat(hasAccessibleStructure(page)).as("login page accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);
                page.fill("#username", "admin");
                page.fill("#password", "admin123");
                page.click("button[type=submit]");
                page.waitForURL("**/admin/dashboard");
                page.locator("#kpiTotalProcessed").waitFor();
                page.locator("#eventsByTypeChart").waitFor();
                assertThat(hasAccessibleStructure(page)).as("dashboard accessibility structure").isTrue();
                AxeTestSupport.assertNoSeriousViolations(page);

                assertThat(noHorizontalOverflow(page)).as("dashboard has no horizontal overflow").isTrue();
                assertThat(headerDirection(page)).isEqualTo("column");
                assertThat(kpiColumnCount(page)).isEqualTo(1);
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

                assertThat(errors).noneMatch(error -> error.contains("Content Security Policy"));
                assertThat(errors).noneMatch(error -> error.contains("Refused to"));
                assertThat(errors).as("unexpected browser console/page errors").isEmpty();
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

                assertThat(noHorizontalOverflow(page)).as("login page fits a 320px viewport").isTrue();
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

    private static boolean noHorizontalOverflow(Page page) {
        return Boolean.TRUE.equals(page.evaluate(
                "() => document.documentElement.scrollWidth <= window.innerWidth + 1"));
    }

    private static String headerDirection(Page page) {
        return (String) page.evaluate(
                "() => getComputedStyle(document.querySelector('header')).flexDirection");
    }

    private static int kpiColumnCount(Page page) {
        String columns = (String) page.evaluate(
                "() => getComputedStyle(document.querySelector('.kpi-grid')).gridTemplateColumns");
        return columns.trim().split("\\s+").length;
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
