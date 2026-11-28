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

package com.example.camelkafka.unit;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.camelkafka.api.EventHeaders;
import com.example.camelkafka.config.KafkaConsumerProperties;
import com.example.camelkafka.route.KafkaConsumerRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the optional consumer route only logs messages and performs no
 * downstream processing, publishing, metrics recording or dead-lettering.
 */
@DisplayName("Unit Tests - log-only Kafka consumer route")
class KafkaConsumerRouteTest {

    private CamelContext context;
    private ProducerTemplate template;
    private ListAppender<ILoggingEvent> appender;
    private Logger routeLogger;

    @BeforeEach
    void setUp() throws Exception {
        context = new DefaultCamelContext();
        Properties placeholders = new Properties();
        placeholders.setProperty("app.kafka.consumer.topic", "events.consumer");
        placeholders.setProperty("camel.component.kafka.brokers", "localhost:9092");
        placeholders.setProperty("app.kafka.consumer.group-id", "consumer-test-group");
        placeholders.setProperty("app.kafka.consumer.auto-offset-reset", "earliest");
        context.getPropertiesComponent().setInitialProperties(placeholders);

        KafkaConsumerProperties properties = new KafkaConsumerProperties();
        properties.setEnabled(true);
        properties.setTopic("events.consumer");
        properties.setGroupId("consumer-test-group");
        context.addRoutes(new KafkaConsumerRoute(properties));
        AdviceWith.adviceWith(context, KafkaConsumerRoute.ROUTE_ID_CONSUMER,
                advice -> advice.replaceFromWith("direct:consumer-test"));
        context.start();
        template = context.createProducerTemplate();

        routeLogger = (Logger) LoggerFactory.getLogger(KafkaConsumerRoute.class);
        appender = new ListAppender<>();
        appender.start();
        routeLogger.addAppender(appender);
    }

    @AfterEach
    void tearDown() throws Exception {
        routeLogger.detachAppender(appender);
        context.stop();
    }

    @Test
    @DisplayName("Logs each consumed message with correlation, topic, offset and payload only")
    void logsConsumedMessageOnly() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(EventHeaders.CORRELATION_ID, "cid-consumer-1");
        headers.put(KafkaConstants.TOPIC, "events.consumer");
        headers.put(KafkaConstants.PARTITION, 0);
        headers.put(KafkaConstants.OFFSET, 42L);

        template.sendBodyAndHeaders("direct:consumer-test", "hello-consumer", headers);

        assertThat(appender.list).hasSize(1);
        String message = appender.list.get(0).getFormattedMessage();
        assertThat(message).contains("kafka_consumer_message")
                .contains("cid-consumer-1")
                .contains("events.consumer")
                .contains("partition=0")
                .contains("offset=42")
                .contains("hello-consumer");
        // The log-only route is the only route registered, so nothing else runs.
        assertThat(context.getRoutes()).hasSize(1);
        assertThat(context.getRoutes().get(0).getId()).isEqualTo(KafkaConsumerRoute.ROUTE_ID_CONSUMER);
    }
}
