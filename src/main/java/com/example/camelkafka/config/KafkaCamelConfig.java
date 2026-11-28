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

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Exposes the Kafka connection settings that are shared by the Camel route and
 * the event-publishing service.
 *
 * <p>Values are resolved from Spring's environment so they can be overridden
 * with environment variables such as {@code KAFKA_BROKERS} and
 * {@code DEFAULT_TOPIC}.</p>
 */
@Configuration
@EnableConfigurationProperties({PublishingProperties.class, DeadLetterProperties.class,
        IdempotencyProperties.class, KafkaClientProperties.class})
public class KafkaCamelConfig {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaCamelConfig.class);

    /** Comma-separated Kafka bootstrap broker list. */
    @Value("${camel.component.kafka.brokers}")
    private String kafkaBrokers;

    /** Topic used when a publish request does not specify one. */
    @Value("${app.kafka.default-topic}")
    private String defaultTopic;

    /** Endpoint that receives exchanges after a publication failure. */
    @Value("${app.kafka.dead-letter-endpoint}")
    private String deadLetterEndpoint;

    /**
     * Creates the configuration holder.
     */
    public KafkaCamelConfig() {
        // Configuration values are injected into the fields by Spring.
    }

    /**
     * Logs the effective Kafka configuration once the context is ready.
     */
    @PostConstruct
    void logConfiguration() {
        LOG.info("kafka_configuration_loaded brokers={} defaultTopic={}", kafkaBrokers, defaultTopic);
    }

    /**
     * Returns the topic used when a publish request omits one.
     *
     * @return configured default topic name
     */
    public String getDefaultTopic() {
        return defaultTopic;
    }

    /**
     * Returns the endpoint that receives failed exchanges.
     *
     * @return dead-letter endpoint URI
     */
    public String getDeadLetterEndpoint() {
        return deadLetterEndpoint;
    }

    /**
     * Returns the configured Kafka bootstrap brokers.
     *
     * @return comma-separated broker list
     */
    public String getKafkaBrokers() {
        return kafkaBrokers;
    }
}
