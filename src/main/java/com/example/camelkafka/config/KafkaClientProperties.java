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

import java.util.HashMap;
import java.util.Map;

/**
 * Typed view of the Camel Kafka client settings shared by the producer route
 * and the administrative health/preflight client.
 *
 * <p>Binding the same {@code camel.component.kafka.*} prefix means the health
 * client receives the same brokers, SASL/TLS settings and timeouts as the
 * producer, instead of a hand-picked subset that can drift.</p>
 */
@ConfigurationProperties(prefix = "camel.component.kafka")
public class KafkaClientProperties {

    /** Comma-separated bootstrap broker list. */
    private String brokers = "localhost:9092";

    /** Producer retry count. */
    private int retries = 3;

    /** Required acknowledgements. */
    private String requestRequiredAcks = "all";

    /** Additional Kafka producer properties, including SASL/TLS settings. */
    private Map<String, String> additionalProperties = new HashMap<>();

    /**
     * Creates the typed configuration for Spring's binder.
     */
    public KafkaClientProperties() {
        // Values are bound from camel.component.kafka.* properties.
    }

    /**
     * Returns the bootstrap broker list.
     *
     * @return broker list
     */
    public String getBrokers() {
        return brokers;
    }

    /**
     * Sets the bootstrap broker list.
     *
     * @param brokers broker list
     */
    public void setBrokers(String brokers) {
        this.brokers = brokers;
    }

    /**
     * Returns the producer retry count.
     *
     * @return retries
     */
    public int getRetries() {
        return retries;
    }

    /**
     * Sets the producer retry count.
     *
     * @param retries retries
     */
    public void setRetries(int retries) {
        this.retries = retries;
    }

    /**
     * Returns the required acknowledgements setting.
     *
     * @return acknowledgements setting
     */
    public String getRequestRequiredAcks() {
        return requestRequiredAcks;
    }

    /**
     * Sets the required acknowledgements setting.
     *
     * @param requestRequiredAcks acknowledgements setting
     */
    public void setRequestRequiredAcks(String requestRequiredAcks) {
        this.requestRequiredAcks = requestRequiredAcks;
    }

    /**
     * Returns additional Kafka client properties.
     *
     * @return property map
     */
    public Map<String, String> getAdditionalProperties() {
        return additionalProperties;
    }

    /**
     * Sets additional Kafka client properties.
     *
     * @param additionalProperties property map
     */
    public void setAdditionalProperties(Map<String, String> additionalProperties) {
        this.additionalProperties = additionalProperties == null ? new HashMap<>() : additionalProperties;
    }
}
