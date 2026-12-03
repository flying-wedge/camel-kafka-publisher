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

import com.microsoft.playwright.Page;
import com.microsoft.playwright.Route;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs axe-core against a Playwright page and fails on serious or critical
 * WCAG 2 A/AA violations.
 */
final class AxeTestSupport {

    private static final Path AXE_SCRIPT = Path.of("src/test/resources/axe.min.js");
    private static final String AXE_URL = "/js/axe-test.js";

    private AxeTestSupport() {
        // Static helper.
    }

    /**
     * Audits the current page. The page must already be fully rendered.
     *
     * @param page Playwright page
     */
    static void assertNoSeriousViolations(Page page) {
        String source;
        try {
            source = Files.readString(AXE_SCRIPT);
        } catch (IOException ex) {
            throw new UncheckedIOException("Unable to read axe-core test script", ex);
        }
        // CSP allows same-origin scripts, so serve axe through an intercepted
        // same-origin URL instead of injecting inline script content.
        page.route("**" + AXE_URL, route -> route.fulfill(
                new Route.FulfillOptions()
                        .setStatus(200)
                        .setContentType("application/javascript")
                        .setBody(source)));
        page.addScriptTag(new Page.AddScriptTagOptions().setUrl(AXE_URL));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> violations = (List<Map<String, Object>>) page.evaluate("""
                async () => {
                  const result = await axe.run(document, {
                    runOnly: { type: 'tag', values: ['wcag2a', 'wcag2aa'] }
                  });
                  return result.violations
                    .filter(v => v.impact === 'serious' || v.impact === 'critical')
                    .map(v => ({id: v.id, impact: v.impact, help: v.help,
                      nodes: v.nodes.map(n => ({target: n.target, html: (n.html || '').slice(0, 200)}))}));
                }
                """);

        assertThat(violations)
                .as("axe serious/critical WCAG violations")
                .isEmpty();
    }
}
