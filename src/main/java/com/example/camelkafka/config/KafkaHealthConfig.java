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

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Creates the shared Kafka {@link AdminClient} used by readiness health checks
 * and the startup preflight.
 */
@Configuration
@EnableConfigurationProperties(KafkaClientProperties.class)
public class KafkaHealthConfig {

    /** Request timeout for admin operations used by health checks. */
    public static final int ADMIN_REQUEST_TIMEOUT_MS = 3000;

    private static final String PROPERTY_SEPARATOR = ".";

    /**
     * Creates the Kafka health configuration.
     */
    public KafkaHealthConfig() {
        // Beans are defined below.
    }

    /**
     * Creates the Kafka admin client from the same typed properties that
     * configure the Camel producer, including SASL/TLS settings.
     *
     * <p>Only transport-relevant entries are forwarded. Producer tuning such as
     * compression, batching or idempotence is irrelevant to the admin client
     * and would otherwise be reported as an unknown config on every health
     * check.</p>
     *
     * @param clientProperties typed Camel Kafka client configuration
     * @return admin client closed when the application context shuts down
     */
    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient(KafkaClientProperties clientProperties) {
        Map<String, Object> properties = new HashMap<>(
                securityProperties(clientProperties.getAdditionalProperties()));
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, clientProperties.getBrokers());
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, ADMIN_REQUEST_TIMEOUT_MS);
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, ADMIN_REQUEST_TIMEOUT_MS);
        return AdminClient.create(properties);
    }

    /**
     * Keeps only the Kafka client properties that affect transport security.
     *
     * @param camelProperties producer properties from the Camel Kafka component
     * @return security-related properties, preserving their original keys
     */
    static Map<String, String> securityProperties(Map<String, String> camelProperties) {
        Map<String, String> security = new HashMap<>();
        if (camelProperties == null) {
            return security;
        }
        camelProperties.forEach((key, value) -> {
            String normalized = key.toLowerCase(Locale.ROOT);
            int separator = normalized.indexOf(PROPERTY_SEPARATOR);
            String prefix = separator > 0 ? normalized.substring(0, separator) : normalized;
            if ("security".equals(prefix) || "sasl".equals(prefix) || "ssl".equals(prefix)) {
                security.put(key, value);
            }
        });
        return security;
    }
}
