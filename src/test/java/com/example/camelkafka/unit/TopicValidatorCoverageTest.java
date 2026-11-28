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
import com.example.camelkafka.service.TopicValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Covers default-topic resolution and allowlist validation edge cases.
 */
@DisplayName("Unit Tests - TopicValidator resolution and allowlist branches")
class TopicValidatorCoverageTest {

    @Test
    @DisplayName("Uses the requested topic and reads a lazy default only when needed")
    void resolvesRequestedTopicAndLazyDefault() {
        TopicValidator validator = new TopicValidator(new PublishingProperties());
        AtomicInteger supplierCalls = new AtomicInteger();

        assertThat(validator.resolve("orders", "fallback")).isEqualTo("orders");
        assertThat(validator.resolve(null, () -> {
            supplierCalls.incrementAndGet();
            return "lazy-default";
        })).isEqualTo("lazy-default");
        assertThat(supplierCalls.get()).isEqualTo(1);
        assertThat(validator.resolve("orders", () -> {
            supplierCalls.incrementAndGet();
            return "unused";
        })).isEqualTo("orders");
        assertThat(supplierCalls.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("Returns an empty topic when no usable default exists")
    void returnsEmptyWhenNoDefaultExists() {
        TopicValidator validator = new TopicValidator(new PublishingProperties());

        assertThat(validator.resolve(null, (Supplier<String>) null)).isEmpty();
        assertThat(validator.resolve("  ", () -> null)).isEmpty();
        assertThat(validator.resolve("", (String) null)).isEmpty();
    }

    @Test
    @DisplayName("Validates topics against the configured allowlist")
    void validatesAgainstAllowlist() {
        PublishingProperties properties = new PublishingProperties();
        properties.setAllowedTopicPattern("^events\\.[a-z]+$");
        TopicValidator validator = new TopicValidator(properties);

        assertThat(validator.isValid("events.orders")).isTrue();
        assertThat(validator.isValid("orders")).isFalse();
        assertThat(validator.isValid((String) null)).isFalse();
        assertThatCode(() -> validator.requireValid("events.orders")).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.requireValid("orders"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TopicValidator.MESSAGE_TOPIC_NOT_ALLOWED);
        assertThatThrownBy(() -> validator.requireValid(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TopicValidator.MESSAGE_TOPIC_NOT_ALLOWED);
    }
}
