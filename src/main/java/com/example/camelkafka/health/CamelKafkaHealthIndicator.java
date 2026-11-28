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

import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.config.KafkaCamelConfig;
import org.apache.camel.CamelContext;
import org.apache.camel.Route;
import org.apache.camel.ServiceStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * Reports Camel and Kafka readiness through the Actuator health endpoint.
 *
 * <p>The indicator is registered as {@code camelKafka}, so its details appear
 * under the readiness group. It checks every Camel route's individual status,
 * not just {@code CamelContext.isStarted()}, so a failed route marks the
 * application not-ready.</p>
 */
@Component("camelKafka")
public class CamelKafkaHealthIndicator implements HealthIndicator {

    /** Detail key for the Camel context status. */
    public static final String DETAIL_CAMEL_STATUS = "camelStatus";

    /** Detail key for the number of Camel routes. */
    public static final String DETAIL_CAMEL_ROUTES = "camelRoutes";

    /** Detail key for routes that are not started. */
    public static final String DETAIL_NOT_READY_ROUTES = "notReadyRoutes";

    /** Detail key for the Kafka broker list. */
    public static final String DETAIL_KAFKA_BROKERS = "kafkaBrokers";

    /** Detail key for the default Kafka topic. */
    public static final String DETAIL_DEFAULT_TOPIC = "defaultTopic";

    private static final Logger LOG = LoggerFactory.getLogger(CamelKafkaHealthIndicator.class);

    private final CamelContext camelContext;
    private final KafkaCamelConfig kafkaCamelConfig;

    /**
     * Creates the health indicator.
     *
     * @param camelContext running Camel context
     * @param kafkaCamelConfig Kafka configuration holder
     */
    public CamelKafkaHealthIndicator(CamelContext camelContext, KafkaCamelConfig kafkaCamelConfig) {
        this.camelContext = camelContext;
        this.kafkaCamelConfig = kafkaCamelConfig;
    }

    /**
     * Evaluates Camel route status and Kafka configuration health.
     *
     * @return health state with Camel and broker details
     */
    @Override
    public Health health() {
        try {
            boolean camelStarted = camelContext.isStarted();
            boolean kafkaConfigured = StringUtils.hasText(kafkaCamelConfig.getKafkaBrokers());
            List<Route> routes = camelContext.getRoutes();
            List<String> notReady = new ArrayList<>();
            for (Route route : routes) {
                ServiceStatus status = camelContext.getRouteController().getRouteStatus(route.getId());
                if (status == null || !status.isStarted()) {
                    notReady.add(route.getId() + ":" + (status == null ? AppStatus.UNKNOWN : status.name()));
                }
            }
            boolean routesReady = notReady.isEmpty();
            boolean up = camelStarted && kafkaConfigured && routesReady;
            Health.Builder builder = up ? Health.up() : Health.down();

            Health health = builder
                    .withDetail(DETAIL_CAMEL_STATUS, camelContext.getStatus().name())
                    .withDetail(DETAIL_CAMEL_ROUTES, routes.size())
                    .withDetail(DETAIL_NOT_READY_ROUTES, notReady)
                    .withDetail(DETAIL_KAFKA_BROKERS, kafkaCamelConfig.getKafkaBrokers())
                    .withDetail(DETAIL_DEFAULT_TOPIC, kafkaCamelConfig.getDefaultTopic())
                    .build();

            if (!up) {
                LOG.warn("health_check_degraded camelStarted={} kafkaConfigured={} notReadyRoutes={}",
                        camelStarted, kafkaConfigured, notReady);
            }
            return health;
        } catch (RuntimeException ex) {
            LOG.error("health_check_failed reason={}", ex.getMessage(), ex);
            return Health.down(ex)
                    .withDetail(DETAIL_CAMEL_STATUS, AppStatus.UNKNOWN)
                    .withDetail(DETAIL_KAFKA_BROKERS, kafkaCamelConfig.getKafkaBrokers())
                    .build();
        }
    }
}
