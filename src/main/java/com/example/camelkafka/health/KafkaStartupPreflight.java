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

package com.example.camelkafka.health;

import com.example.camelkafka.config.KafkaCamelConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Verifies that required topics exist and that the credentials have the ACLs
 * needed to describe them.
 *
 * <p>Disabled by default so a local run does not require a broker. Production
 * profiles enable it; a missing topic or authorization failure then fails
 * startup instead of surfacing as a runtime publishing outage.</p>
 */
@Component
public class KafkaStartupPreflight implements ApplicationRunner {

    /** Health detail key for the preflight status. */
    public static final String DETAIL_PREFLIGHT = "preflight";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaStartupPreflight.class);

    private final AdminClient adminClient;
    private final KafkaCamelConfig kafkaCamelConfig;
    private final boolean enabled;
    private final long timeoutMs;

    /**
     * Creates the preflight runner.
     *
     * @param adminClient Kafka admin client
     * @param kafkaCamelConfig topic configuration
     * @param enabled whether the preflight runs
     * @param timeoutMs maximum time to wait for metadata
     */
    public KafkaStartupPreflight(AdminClient adminClient, KafkaCamelConfig kafkaCamelConfig,
                                 @Value("${app.kafka.preflight-enabled:false}") boolean enabled,
                                 @Value("${app.kafka.health-timeout-ms:3000}") long timeoutMs) {
        this.adminClient = adminClient;
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.enabled = enabled;
        this.timeoutMs = timeoutMs;
    }

    /**
     * Runs the preflight when enabled.
     *
     * @param args application arguments
     * @throws Exception when the broker rejects metadata access
     */
    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (!enabled) {
            LOG.info("kafka_preflight_skipped reason=disabled");
            return;
        }
        Set<String> topics = adminClient.listTopics().names().get(timeoutMs, TimeUnit.MILLISECONDS);
        String defaultTopic = kafkaCamelConfig.getDefaultTopic();
        if (defaultTopic != null && !topics.contains(defaultTopic)) {
            throw new IllegalStateException("Kafka preflight failed: default topic '" + defaultTopic
                    + "' does not exist or is not visible with the configured ACLs");
        }
        String dlqTopic = kafkaTopicFromEndpoint(kafkaCamelConfig.getDeadLetterEndpoint());
        if (dlqTopic != null && !topics.contains(dlqTopic)) {
            throw new IllegalStateException("Kafka preflight failed: DLQ topic '" + dlqTopic
                    + "' does not exist or is not visible with the configured ACLs");
        }
        LOG.info("kafka_preflight_passed defaultTopic={} dlqTopic={} accessibleTopics={}",
                defaultTopic, dlqTopic, topics.size());
    }

    /**
     * Extracts a topic name from a Kafka endpoint URI.
     *
     * @param endpoint endpoint URI such as {@code kafka:events.dlq?retries=3}
     * @return topic name, or {@code null} when the endpoint is not Kafka
     */
    public static String kafkaTopicFromEndpoint(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("kafka:")) {
            return null;
        }
        String remainder = endpoint.substring("kafka:".length());
        int query = remainder.indexOf('?');
        String topic = query >= 0 ? remainder.substring(0, query) : remainder;
        return topic.isBlank() ? null : topic;
    }
}
