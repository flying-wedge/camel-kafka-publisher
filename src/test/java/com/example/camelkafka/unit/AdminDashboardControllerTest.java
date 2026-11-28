package com.example.camelkafka.unit;

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.controller.AdminDashboardController;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.service.MessageMetricsService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.ui.ExtendedModelMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - Admin dashboard controller")
class AdminDashboardControllerTest {

    @Mock
    private MessageMetricsService metricsService;

    @Mock
    private KafkaCamelConfig kafkaCamelConfig;

    @Mock
    private SecurityHardeningProperties hardeningProperties;

    @InjectMocks
    private AdminDashboardController controller;

    @Test
    @DisplayName("Renders the login view")
    void rendersLoginPage() {
        assertThat(controller.loginPage()).isEqualTo("login");
    }

    @Test
    @DisplayName("Renders the dashboard for an authenticated administrator")
    void rendersDashboardForAuthenticatedUser() {
        DashboardMetrics metrics = new DashboardMetrics();
        metrics.setTotalProcessed(3);
        when(metricsService.getDashboardMetrics()).thenReturn(metrics);
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");
        when(hardeningProperties.isAllowMetricsReset()).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(controller, "refreshIntervalMs", 3000L);

        ExtendedModelMap model = new ExtendedModelMap();
        String view = controller.adminDashboard(model,
                new UsernamePasswordAuthenticationToken("admin", "n/a"));

        assertThat(view).isEqualTo("admin/dashboard");
        assertThat(model.get("metrics")).isSameAs(metrics);
        assertThat(model.get("username")).isEqualTo("admin");
        assertThat(model.get("defaultTopic")).isEqualTo("events.general");
        assertThat(model.get("kafkaBrokers")).isEqualTo("localhost:9092");
        assertThat(model.get("allowMetricsReset")).isEqualTo(true);
        assertThat(model.get("refreshIntervalMs")).isEqualTo(3000L);
    }

    @Test
    @DisplayName("Uses the fallback username when authentication is absent")
    void rendersDashboardWithoutAuthentication() {
        when(metricsService.getDashboardMetrics()).thenReturn(new DashboardMetrics());
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");
        when(hardeningProperties.isAllowMetricsReset()).thenReturn(true);

        ExtendedModelMap model = new ExtendedModelMap();
        controller.adminDashboard(model, null);

        assertThat(model.get("username")).isEqualTo("Admin");
    }
}
