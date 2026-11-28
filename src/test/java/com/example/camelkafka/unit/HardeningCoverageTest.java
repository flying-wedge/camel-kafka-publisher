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

import com.example.camelkafka.config.KafkaConsumerProperties;
import com.example.camelkafka.config.PublishingProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - hardening property accessors and validation")
class HardeningCoverageTest {

    @Test
    @DisplayName("Kafka consumer properties expose defaults and bound overrides")
    void kafkaConsumerPropertiesRoundTrip() {
        KafkaConsumerProperties properties = new KafkaConsumerProperties();
        assertThat(properties.isEnabled()).isFalse();
        assertThat(properties.getTopic()).isEqualTo("events.consumer");
        assertThat(properties.getGroupId()).isEqualTo("camel-kafka-consumer");
        assertThat(properties.getAutoOffsetReset()).isEqualTo("earliest");

        properties.setEnabled(true);
        properties.setTopic("orders.consumer");
        properties.setGroupId("orders-group");
        properties.setAutoOffsetReset("latest");

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getTopic()).isEqualTo("orders.consumer");
        assertThat(properties.getGroupId()).isEqualTo("orders-group");
        assertThat(properties.getAutoOffsetReset()).isEqualTo("latest");
    }

    @Test
    @DisplayName("Accepts a valid topic allowlist regex")
    void acceptsValidTopicPattern() {
        PublishingProperties properties = new PublishingProperties();
        properties.setAllowedTopicPattern("^orders\\.[A-Za-z0-9-]{1,20}$");
        assertThat(properties.getAllowedTopicPattern()).isEqualTo("^orders\\.[A-Za-z0-9-]{1,20}$");

        properties.setAllowedTopicPattern(PublishingProperties.DEFAULT_TOPIC_PATTERN);
        assertThat(properties.getAllowedTopicPattern()).isEqualTo(PublishingProperties.DEFAULT_TOPIC_PATTERN);
    }

    @Test
    @DisplayName("Rejects null and blank topic patterns")
    void rejectsBlankTopicPattern() {
        PublishingProperties properties = new PublishingProperties();
        assertThatThrownBy(() -> properties.setAllowedTopicPattern(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be blank");
        assertThatThrownBy(() -> properties.setAllowedTopicPattern("   "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be blank");
        assertThat(properties.getAllowedTopicPattern()).isEqualTo(PublishingProperties.DEFAULT_TOPIC_PATTERN);
    }

    @Test
    @DisplayName("Rejects an oversized topic pattern")
    void rejectsOversizedTopicPattern() {
        PublishingProperties properties = new PublishingProperties();
        String oversized = "a".repeat(PublishingProperties.MAX_TOPIC_PATTERN_LENGTH + 1);
        assertThatThrownBy(() -> properties.setAllowedTopicPattern(oversized))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at most");
    }

    @Test
    @DisplayName("Rejects a syntactically invalid regex")
    void rejectsInvalidRegex() {
        PublishingProperties properties = new PublishingProperties();
        assertThatThrownBy(() -> properties.setAllowedTopicPattern("([a-z]+"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not a valid regex");
    }

    @Test
    @DisplayName("Rejects nested repetition that can backtrack catastrophically")
    void rejectsNestedQuantifiers() {
        PublishingProperties properties = new PublishingProperties();
        assertThatThrownBy(() -> properties.setAllowedTopicPattern("(a+)+$"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested quantifiers");
        assertThatThrownBy(() -> properties.setAllowedTopicPattern("(a{1,3})+$"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested quantifiers");
        assertThat(properties.getAllowedTopicPattern()).isEqualTo(PublishingProperties.DEFAULT_TOPIC_PATTERN);
    }
}
