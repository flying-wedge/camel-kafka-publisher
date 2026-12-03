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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * Thin adapter exposing the Kafka connection settings used by the Camel route,
 * the health client and the administrative API.
 *
 * <p>Bootstrap brokers are read from {@link KafkaClientProperties}, the single
 * typed binding for {@code camel.component.kafka.*}, instead of a second
 * {@code @Value} binding that could drift. The remaining application-level
 * topic settings are injected into the constructor. The public accessors are
 * retained because callers across packages depend on them.</p>
 */
@Configuration
public class KafkaCamelConfig {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaCamelConfig.class);

    /** Comma-separated Kafka bootstrap broker list. */
    private String kafkaBrokers;

    /** Topic used when a publish request does not specify one. */
    private String defaultTopic;

    /** Endpoint that receives exchanges after a publication failure. */
    private String deadLetterEndpoint;

    /**
     * Creates the holder for direct construction, for example in unit tests.
     */
    public KafkaCamelConfig() {
        // Configuration values may be supplied by the caller before use.
    }

    /**
     * Creates the adapter backed by the typed Kafka client properties.
     *
     * @param clientProperties shared Camel Kafka client configuration
     * @param defaultTopic configured default topic name
     * @param deadLetterEndpoint configured dead-letter endpoint URI
     */
    @Autowired
    public KafkaCamelConfig(KafkaClientProperties clientProperties,
                            @Value("${app.kafka.default-topic}") String defaultTopic,
                            @Value("${app.kafka.dead-letter-endpoint}") String deadLetterEndpoint) {
        this.kafkaBrokers = clientProperties.getBrokers();
        this.defaultTopic = defaultTopic;
        this.deadLetterEndpoint = deadLetterEndpoint;
    }

    /**
     * Logs the effective Kafka configuration once the context is ready.
     */
    @PostConstruct
    void logConfiguration() {
        LOG.debug("kafka_configuration_loaded brokers={} defaultTopic={}", kafkaBrokers, defaultTopic);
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
