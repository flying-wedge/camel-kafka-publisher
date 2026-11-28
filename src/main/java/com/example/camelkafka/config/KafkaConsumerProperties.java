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

package com.example.camelkafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Settings for the optional log-only Kafka consumer route.
 *
 * <p>Bound from {@code app.kafka.consumer.*} with the following environment
 * overrides: {@code KAFKA_CONSUMER_ENABLED}, {@code KAFKA_CONSUMER_TOPIC},
 * {@code KAFKA_CONSUMER_GROUP} and {@code KAFKA_CONSUMER_AUTO_OFFSET_RESET}.
 * The consumer is <strong>disabled by default</strong>: no consumer group is
 * created and no additional Kafka connection is opened unless the flag is
 * explicitly enabled, so existing tests and deployments are unaffected. The
 * default topic ({@code events.consumer}) is deliberately distinct from the
 * producer's default topic.</p>
 */
@Component
@ConfigurationProperties(prefix = "app.kafka.consumer")
public class KafkaConsumerProperties {

    /** Whether the log-only consumer route is registered. */
    private boolean enabled = false;

    /** Kafka topic consumed by the log-only route. */
    private String topic = "events.consumer";

    /** Kafka consumer group identifier. */
    private String groupId = "camel-kafka-consumer";

    /** Position used when the consumer group has no committed offset. */
    private String autoOffsetReset = "earliest";

    /**
     * Creates the default consumer configuration.
     */
    public KafkaConsumerProperties() {
        // Values are bound from app.kafka.consumer.* properties.
    }

    /**
     * Returns whether the consumer route is enabled.
     *
     * @return {@code true} when the route should be registered
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Enables or disables the consumer route.
     *
     * @param enabled whether the route should be registered
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Returns the consumed topic.
     *
     * @return topic name
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Sets the consumed topic.
     *
     * @param topic topic name
     */
    public void setTopic(String topic) {
        this.topic = topic;
    }

    /**
     * Returns the consumer group identifier.
     *
     * @return group identifier
     */
    public String getGroupId() {
        return groupId;
    }

    /**
     * Sets the consumer group identifier.
     *
     * @param groupId group identifier
     */
    public void setGroupId(String groupId) {
        this.groupId = groupId;
    }

    /**
     * Returns the initial offset policy.
     *
     * @return auto-offset-reset setting
     */
    public String getAutoOffsetReset() {
        return autoOffsetReset;
    }

    /**
     * Sets the initial offset policy.
     *
     * @param autoOffsetReset auto-offset-reset setting
     */
    public void setAutoOffsetReset(String autoOffsetReset) {
        this.autoOffsetReset = autoOffsetReset;
    }
}
