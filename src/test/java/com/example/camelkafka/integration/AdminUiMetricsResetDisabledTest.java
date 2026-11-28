package com.example.camelkafka.integration;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies that the dashboard hides operational controls that are disabled by
 * configuration.
 */
@SpringBootTest(properties = {
        "camel.component.kafka.brokers=localhost:9092",
        "app.security.hardening.allow-metrics-reset=false"
})
@AutoConfigureMockMvc
@DisplayName("Integration Tests - Admin dashboard UI with reset disabled")
class AdminUiMetricsResetDisabledTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Hides the reset button but keeps the refresh control")
    void hidesResetButton() throws Exception {
        MvcResult result = mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isOk())
                .andReturn();

        Document document = Jsoup.parse(result.getResponse().getContentAsString());

        assertThat(document.getElementById("resetBtn")).isNull();
        assertThat(document.getElementById("refreshBtn")).isNotNull();
        assertThat(document.getElementById("publishForm")).isNotNull();
    }
}
