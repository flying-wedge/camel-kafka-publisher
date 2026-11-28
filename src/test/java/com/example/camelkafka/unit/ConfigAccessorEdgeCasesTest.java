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

import com.example.camelkafka.config.KafkaClientProperties;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.service.PublishBulkhead;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - configuration accessors and bulkhead edges")
class ConfigAccessorEdgeCasesTest {

    @Test
    @DisplayName("KafkaClientProperties defaults and null-safe additional properties")
    void kafkaClientProperties() {
        KafkaClientProperties properties = new KafkaClientProperties();
        assertThat(properties.getBrokers()).isEqualTo("localhost:9092");
        assertThat(properties.getRetries()).isEqualTo(3);
        assertThat(properties.getRequestRequiredAcks()).isEqualTo("all");
        assertThat(properties.getAdditionalProperties()).isEmpty();

        properties.setBrokers("broker:9092");
        properties.setRetries(5);
        properties.setRequestRequiredAcks("1");
        properties.setAdditionalProperties(null);

        assertThat(properties.getBrokers()).isEqualTo("broker:9092");
        assertThat(properties.getRetries()).isEqualTo(5);
        assertThat(properties.getRequestRequiredAcks()).isEqualTo("1");
        assertThat(properties.getAdditionalProperties()).isEmpty();
    }

    @Test
    @DisplayName("PublishingProperties exposes the reliability settings")
    void publishingReliabilityAccessors() {
        PublishingProperties properties = new PublishingProperties();
        properties.setMaxBatchDurationMs(1234L);
        properties.setMaxConcurrentPublishes(7);
        properties.setCircuitFailureThreshold(9);
        properties.setCircuitOpenMs(4321L);
        properties.setBulkheadWaitMs(12L);

        assertThat(properties.getMaxBatchDurationMs()).isEqualTo(1234L);
        assertThat(properties.getMaxConcurrentPublishes()).isEqualTo(7);
        assertThat(properties.getCircuitFailureThreshold()).isEqualTo(9);
        assertThat(properties.getCircuitOpenMs()).isEqualTo(4321L);
        assertThat(properties.getBulkheadWaitMs()).isEqualTo(12L);
        assertThat(PublishingProperties.DEFAULT_TOPIC_PATTERN).startsWith("^");
    }

    @Test
    @DisplayName("Bulkhead restores the interrupt flag when interrupted")
    void bulkheadInterrupt() {
        PublishingProperties properties = new PublishingProperties();
        properties.setMaxConcurrentPublishes(1);
        properties.setBulkheadWaitMs(1000L);
        PublishBulkhead bulkhead = new PublishBulkhead(properties);
        assertThat(bulkhead.tryAcquire()).isTrue();

        Thread.currentThread().interrupt();
        try {
            assertThat(bulkhead.tryAcquire()).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
            bulkhead.release();
        }
    }

    @Test
    @DisplayName("Size limiter exposes its configured limit")
    void payloadExceptionLimit() {
        com.example.camelkafka.security.SizeLimitingInputStream.PayloadTooLargeException exception =
                new com.example.camelkafka.security.SizeLimitingInputStream.PayloadTooLargeException(42L);
        assertThat(exception.getLimit()).isEqualTo(42L);
        assertThatThrownBy(() -> {
            throw exception;
        }).isInstanceOf(java.io.IOException.class);
    }
}
