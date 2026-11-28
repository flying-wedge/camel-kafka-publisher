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

package com.example.camelkafka.service;

import com.example.camelkafka.config.PublishingProperties;

import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Single implementation of default-topic resolution and allowlist validation.
 *
 * <p>Both the HTTP publishing service and the Camel ingress route delegate to
 * this class, so a topic that is accepted by one path is accepted by the other.
 * The pattern is compiled once and is never interpolated into an endpoint URI.</p>
 */
public final class TopicValidator {

    /** Generic message returned when a topic is outside the allowlist. */
    public static final String MESSAGE_TOPIC_NOT_ALLOWED =
            "Topic is not permitted by the configured allowlist";

    private final Pattern allowedTopicPattern;

    /**
     * Creates a validator from the configured allowlist.
     *
     * @param properties publishing settings holding the topic pattern
     */
    public TopicValidator(PublishingProperties properties) {
        this.allowedTopicPattern = Pattern.compile(properties.getAllowedTopicPattern());
    }

    /**
     * Resolves the effective topic, falling back to the configured default.
     *
     * @param requestedTopic requested topic, which may be {@code null} or blank
     * @param defaultTopic configured default topic
     * @return effective topic, or an empty string when no default exists
     */
    public String resolve(String requestedTopic, String defaultTopic) {
        return resolve(requestedTopic, () -> defaultTopic);
    }

    /**
     * Resolves the effective topic with a lazily read default.
     *
     * @param requestedTopic requested topic, which may be {@code null} or blank
     * @param defaultTopic supplies the configured default topic only when needed
     * @return effective topic, or an empty string when no default exists
     */
    public String resolve(String requestedTopic, Supplier<String> defaultTopic) {
        if (requestedTopic != null && !requestedTopic.isBlank()) {
            return requestedTopic;
        }
        String topic = defaultTopic == null ? null : defaultTopic.get();
        return topic == null ? "" : topic;
    }

    /**
     * Returns whether a topic matches the compiled allowlist.
     *
     * @param topic topic to check
     * @return {@code true} when the topic is permitted
     */
    public boolean isValid(String topic) {
        return topic != null && allowedTopicPattern.matcher(topic).matches();
    }

    /**
     * Validates a topic or throws the shared rejection error.
     *
     * @param topic topic to validate
     * @throws IllegalArgumentException when the topic is not permitted
     */
    public void requireValid(String topic) {
        if (!isValid(topic)) {
            throw new IllegalArgumentException(MESSAGE_TOPIC_NOT_ALLOWED);
        }
    }
}
