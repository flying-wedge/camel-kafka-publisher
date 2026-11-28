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

import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Single registration point for every typed configuration-properties holder.
 *
 * <p>The scan discovers all {@code @ConfigurationProperties} classes in this
 * package, including ones added later. The explicit list keeps the beans that
 * collaborators inject directly available in narrow MVC slices where package
 * scanning is filtered, so no configuration class needs its own
 * {@code @EnableConfigurationProperties}. In particular,
 * {@link KafkaClientProperties} must be registered for
 * {@link KafkaCamelConfig}, and {@link KafkaConsumerProperties} for the
 * optional log-only consumer route.</p>
 */
@Configuration
@ConfigurationPropertiesScan
@EnableConfigurationProperties({
        SecurityProperties.class,
        SecurityHardeningProperties.class,
        OidcProperties.class,
        PublishingProperties.class,
        DeadLetterProperties.class,
        IdempotencyProperties.class,
        KafkaClientProperties.class,
        KafkaConsumerProperties.class,
        ObservabilityProperties.class,
        OpenApiProperties.class
})
public class ApplicationPropertiesConfig {

    /**
     * Creates the properties registration configuration.
     */
    public ApplicationPropertiesConfig() {
        // Beans are contributed by the scan and the explicit registration.
    }
}
