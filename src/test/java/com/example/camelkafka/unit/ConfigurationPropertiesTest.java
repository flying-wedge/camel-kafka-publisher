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
        properties.setCspUpgradeInsecureRequests(true);
        properties.setTrustedProxyRanges(java.util.List.of("10.0.0.0/8"));
        properties.setLoginMaxAttempts(7);

        assertThat(properties.isRateLimitEnabled()).isFalse();
        assertThat(properties.getMaxRequestsPerMinute()).isEqualTo(1200);
        assertThat(properties.getMaxRequestBytes()).isEqualTo(2048);
        assertThat(properties.isAllowMetricsReset()).isFalse();
        assertThat(properties.isCspUpgradeInsecureRequests()).isTrue();
        assertThat(properties.getTrustedProxyRanges()).containsExactly("10.0.0.0/8");
        assertThat(properties.getLoginMaxAttempts()).isEqualTo(7);

        properties.setCspUpgradeInsecureRequests(false);
        assertThat(properties.isCspUpgradeInsecureRequests()).isFalse();
    }
}
