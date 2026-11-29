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

package com.example.camelkafka.support;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.camelkafka.config.KafkaConsumerProperties;
import com.example.camelkafka.route.KafkaConsumerRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.impl.DefaultCamelContext;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Shared harness for log-only consumer route tests.
 *
 * <p>Starts a standalone Camel context with the Kafka consumer endpoint
 * replaced by an in-memory direct endpoint and captures the route's logback
 * output so both consumer test classes exercise the same fixture.</p>
 */
public abstract class ConsumerRouteTestSupport {

    protected CamelContext context;
    protected ProducerTemplate template;
    protected ListAppender<ILoggingEvent> appender;

    private Logger routeLogger;

    /**
     * Starts a consumer route with a replaced ingress endpoint.
     *
     * @param topic configured fallback topic
     * @param groupId consumer group id
     * @param directUri in-memory endpoint replacing the Kafka consumer
     * @throws Exception when the context cannot be advised or started
     */
    protected void startConsumerRoute(String topic, String groupId, String directUri) throws Exception {
        context = new DefaultCamelContext();
        Properties placeholders = new Properties();
        placeholders.setProperty("app.kafka.consumer.topic", topic);
        placeholders.setProperty("camel.component.kafka.brokers", "localhost:9092");
        placeholders.setProperty("app.kafka.consumer.group-id", groupId);
        placeholders.setProperty("app.kafka.consumer.auto-offset-reset", "earliest");
        context.getPropertiesComponent().setInitialProperties(placeholders);

        KafkaConsumerProperties properties = new KafkaConsumerProperties();
        properties.setEnabled(true);
        properties.setTopic(topic);
        properties.setGroupId(groupId);
        context.addRoutes(new KafkaConsumerRoute(properties));
        AdviceWith.adviceWith(context, KafkaConsumerRoute.ROUTE_ID_CONSUMER,
                advice -> advice.replaceFromWith(directUri));
        context.start();
        template = context.createProducerTemplate();

        routeLogger = (Logger) LoggerFactory.getLogger(KafkaConsumerRoute.class);
        appender = new ListAppender<>();
        appender.start();
        routeLogger.addAppender(appender);
    }

    /**
     * Stops the context and detaches the log appender.
     *
     * @throws Exception when the context cannot be stopped
     */
    protected void stopConsumerRoute() throws Exception {
        routeLogger.detachAppender(appender);
        context.stop();
    }
}
