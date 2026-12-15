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

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared assertions and navigation helpers for the Playwright browser tests.
 */
final class BrowserTestSupport {

    private BrowserTestSupport() {
        // Static helper.
    }

    static Browser launch(Playwright playwright) {
        String engine = System.getProperty("browser", "chromium").trim().toLowerCase(Locale.ROOT);
        BrowserType type = switch (engine) {
            case "chromium" -> playwright.chromium();
            case "firefox" -> playwright.firefox();
            case "webkit" -> playwright.webkit();
            default -> throw new IllegalArgumentException("Unsupported browser engine: " + engine);
        };
        return type.launch(new BrowserType.LaunchOptions().setHeadless(true));
    }

    static List<String> collectErrors(Page page) {
        List<String> errors = new CopyOnWriteArrayList<>();
        page.onConsoleMessage(message -> {
            if ("error".equals(message.type())) {
                errors.add(message.text());
            }
        });
        page.onPageError(errors::add);
        return errors;
    }

    static void assertCleanBrowserErrors(List<String> errors) {
        assertThat(errors).noneMatch(error -> error.contains("Content Security Policy"));
        assertThat(errors).noneMatch(error -> error.contains("Refused to"));
        assertThat(errors).as("unexpected browser console/page errors").isEmpty();
    }

    static void login(Page page, String baseUrl, String username, String password) {
        page.navigate(baseUrl + "/login");
        page.fill("#username", username);
        page.fill("#password", password);
        page.click("button[type=submit]");
    }

    static void waitForDashboardRefresh(Page page) {
        page.locator("#kpiTotalProcessed").waitFor();
        page.waitForFunction(
                "() => document.getElementById('refreshStatus')?.dataset.state === 'ok'");
    }

    static boolean hasAccessibleStructure(Page page) {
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

    static boolean noHorizontalOverflow(Page page) {
        return Boolean.TRUE.equals(page.evaluate(
                "() => document.documentElement.scrollWidth <= window.innerWidth + 1"));
    }

    static String computedStyle(Page page, String selector, String property) {
        return (String) page.evaluate(
                "([selector, property]) => getComputedStyle(document.querySelector(selector))[property]",
                List.of(selector, property));
    }

    static int columnCount(Page page, String selector) {
        String columns = computedStyle(page, selector, "gridTemplateColumns");
        return columns.trim().split("\\s+").length;
    }
}
