package com.example.camelkafka.integration;

import com.example.camelkafka.observability.CspNonceFilter;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Attribute;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Renders the admin dashboard through the full security and MVC stack and
 * asserts the actual HTML that a browser receives.
 */
@SpringBootTest(properties = {
        "camel.component.kafka.brokers=localhost:9092",
        "app.kafka.default-topic=events.general",
        "app.ui.refresh-interval-ms=2500",
        "app.security.hardening.allow-metrics-reset=true"
})
@AutoConfigureMockMvc
@DisplayName("Integration Tests - Admin dashboard UI")
class AdminUiIntegrationTest {

    private static final String DASHBOARD_TITLE =
            "Admin Dashboard - Apache Camel Kafka Middleware";

    @Autowired
    private MockMvc mockMvc;

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Renders the dashboard with nonce-based CSP, local assets and all controls")
    void rendersDashboard() throws Exception {
        MvcResult result = mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_HTML))
                .andExpect(header().string("X-Frame-Options", "DENY"))
                .andExpect(header().string("X-Content-Type-Options", "nosniff"))
                .andExpect(header().exists(CspNonceFilter.HEADER_NAME))
                .andReturn();

        String html = result.getResponse().getContentAsString();
        String policy = result.getResponse().getHeader(CspNonceFilter.HEADER_NAME);
        Document document = Jsoup.parse(html);

        assertThat(document.title()).isEqualTo(DASHBOARD_TITLE);
        assertThat(document.selectFirst("h1").text()).contains("Apache Camel Kafka Middleware");

        Element inlineScript = document.selectFirst("script[nonce]");
        assertThat(inlineScript).isNotNull();
        String nonce = inlineScript.attr("nonce");
        assertThat(nonce).isNotBlank();
        assertThat(policy).contains("script-src 'self' 'nonce-" + nonce + "'");
        assertThat(policy).doesNotContain("script-src 'self' 'unsafe-inline'");

        List<String> scriptSources = document.select("script[src]").stream()
                .map(element -> element.attr("src"))
                .toList();
        assertThat(scriptSources).containsExactly("/js/chart.umd.min.js");
        assertThat(html).doesNotContain("cdn.jsdelivr.net").doesNotContain("unpkg.com");

        List<String> eventHandlers = document.getAllElements().stream()
                .flatMap(element -> element.attributes().asList().stream())
                .map(Attribute::getKey)
                .map(key -> key.toLowerCase(Locale.ROOT))
                .filter(key -> key.startsWith("on"))
                .toList();
        assertThat(eventHandlers).isEmpty();

        assertThat(document.getElementById("autoRefreshCheckbox")).isNotNull();
        assertThat(document.getElementById("refreshBtn")).isNotNull();
        assertThat(document.getElementById("resetBtn")).isNotNull();
        assertThat(document.getElementById("publishForm")).isNotNull();
        assertThat(document.getElementById("pubEventType")).isNotNull();
        assertThat(document.getElementById("pubTopic")).isNotNull();
        assertThat(document.getElementById("pubKey")).isNotNull();
        assertThat(document.getElementById("pubPayload")).isNotNull();
        assertThat(document.getElementById("eventsByTypeChart")).isNotNull();
        assertThat(document.getElementById("eventsByTopicChart")).isNotNull();

        List<String> templates = document.select(".template-pill[data-template]").stream()
                .map(element -> element.attr("data-template"))
                .toList();
        assertThat(templates).containsExactly(
                "ORDER_CREATED", "PAYMENT_PROCESSED", "USER_SIGNUP", "INVENTORY_ALERT");

        assertThat(html).contains("const refreshIntervalMs = 2500");
        assertThat(html).contains("Auto-refresh (");
        assertThat(html).contains("2.5");
        assertThat(html).contains("events.general");
        assertThat(html).contains("localhost:9092");
    }

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Serves the same dashboard from the /admin root")
    void rendersDashboardFromAdminRoot() throws Exception {
        mockMvc.perform(get("/admin"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_HTML))
                .andExpect(content().string(org.hamcrest.Matchers.containsString(DASHBOARD_TITLE)));
    }

    @Test
    @DisplayName("Serves Chart.js locally with a JavaScript content type")
    void servesChartJsLocally() throws Exception {
        MvcResult result = mockMvc.perform(get("/js/chart.umd.min.js"))
                .andExpect(status().isOk())
                .andReturn();

        assertThat(result.getResponse().getContentType()).contains("javascript");
        assertThat(result.getResponse().getContentAsByteArray()).hasSizeGreaterThan(100_000);
    }
}
