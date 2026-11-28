package com.example.camelkafka.unit;

import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.config.SecurityHardeningProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - externalized hardening properties")
class ConfigurationPropertiesTest {

    @Test
    @DisplayName("PublishingProperties exposes allowlist, batch and retry settings")
    void publishingPropertiesAccessors() {
        PublishingProperties properties = new PublishingProperties();
        properties.setAllowedTopicPattern("events\\..*");
        properties.setMaxBatchSize(50);
        properties.setMaxRedeliveries(4);
        properties.setRedeliveryDelayMs(250);
        properties.setRedeliveryBackoffMultiplier(1.5);

        assertThat(properties.getAllowedTopicPattern()).isEqualTo("events\\..*");
        assertThat(properties.getMaxBatchSize()).isEqualTo(50);
        assertThat(properties.getMaxRedeliveries()).isEqualTo(4);
        assertThat(properties.getRedeliveryDelayMs()).isEqualTo(250);
        assertThat(properties.getRedeliveryBackoffMultiplier()).isEqualTo(1.5);
    }

    @Test
    @DisplayName("SecurityHardeningProperties exposes HTTP protection settings")
    void securityHardeningPropertiesAccessors() {
        SecurityHardeningProperties properties = new SecurityHardeningProperties();
        properties.setRateLimitEnabled(false);
        properties.setMaxRequestsPerMinute(1200);
        properties.setMaxRequestBytes(2048);
        properties.setAllowMetricsReset(false);
        properties.setTrustForwardedFor(true);

        assertThat(properties.isRateLimitEnabled()).isFalse();
        assertThat(properties.getMaxRequestsPerMinute()).isEqualTo(1200);
        assertThat(properties.getMaxRequestBytes()).isEqualTo(2048);
        assertThat(properties.isAllowMetricsReset()).isFalse();
        assertThat(properties.isTrustForwardedFor()).isTrue();
    }
}
