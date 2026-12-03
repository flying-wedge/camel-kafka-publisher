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

package com.example.camelkafka.integration;

import com.example.camelkafka.route.KafkaConsumerRoute;
import org.apache.camel.CamelContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that enabling the optional consumer route does not create an
 * ambiguous configuration bean and that the route actually starts.
 */
@SpringBootTest(properties = {
        "server.port=0",
        "management.server.port=0",
        "app.kafka.consumer.enabled=true",
        "camel.component.kafka.brokers=${spring.embedded.kafka.brokers}"
})
@EmbeddedKafka(partitions = 1, topics = "events.consumer")
@DirtiesContext
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - optional Kafka consumer route")
class KafkaConsumerRouteContextTest {

    @Autowired
    private CamelContext camelContext;

    @Test
    @DisplayName("Enabled consumer route starts with a single configuration bean")
    void enabledConsumerRouteStarts() {
        assertThat(camelContext.getRoute(KafkaConsumerRoute.ROUTE_ID_CONSUMER)).isNotNull();
    }
}
