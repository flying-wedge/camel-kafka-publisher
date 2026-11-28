package com.example.camelkafka.integration;

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.SecurityConfig;
import com.example.camelkafka.controller.AdminDashboardController;
import com.example.camelkafka.controller.AdminMetricsRestController;
import com.example.camelkafka.controller.ObservabilityRestController;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.observability.ObservabilityMetrics;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.service.MessageMetricsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {
        AdminDashboardController.class,
        AdminMetricsRestController.class,
        ObservabilityRestController.class
})
@Import(SecurityConfig.class)
class AdminSecurityIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private MessageMetricsService metricsService;

    @MockBean
    private KafkaCamelConfig kafkaCamelConfig;

    @MockBean
    private ObservabilityService observabilityService;

    @MockBean
    private ObservabilityMetrics observabilityMetrics;

    @BeforeEach
    void setUp() {
        when(metricsService.getDashboardMetrics()).thenReturn(new DashboardMetrics());
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");

        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setApplication("camel-kafka-publisher");
        snapshot.setVersion("1.0.0-TEST");
        snapshot.setCamelStatus("Started");
        when(observabilityService.snapshot()).thenReturn(snapshot);
    }

    @Test
    void unauthenticatedAccessToAdminRedirectsToLogin() throws Exception {
        mockMvc.perform(get("/admin/dashboard").accept(MediaType.TEXT_HTML))
                .andExpect(status().is3xxRedirection());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToAdminForbidden() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToAdminMetricsApiForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "regular_user", roles = {"USER"})
    void regularUserAccessToObservabilityApiForbidden() throws Exception {
        mockMvc.perform(get("/api/v1/admin/observability"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToAdminDashboardAllowed() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isOk());
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToAdminMetricsApiAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/admin/metrics"))
                .andExpect(status().isOk());
    }

    @Test
    @WithMockUser(username = "admin_user", roles = {"ADMIN"})
    void adminUserAccessToObservabilityApiAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/admin/observability"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.application").value("camel-kafka-publisher"))
                .andExpect(jsonPath("$.camelStatus").value("Started"));
    }

    @Test
    void publicObservabilityHealthAllowed() throws Exception {
        mockMvc.perform(get("/api/v1/observability/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }
}
