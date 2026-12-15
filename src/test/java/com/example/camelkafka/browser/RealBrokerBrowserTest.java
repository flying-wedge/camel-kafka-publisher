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

package com.example.camelkafka.browser;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Real-broker browser journey: publishes through the dashboard publisher and
 * confirms the event arrives in Kafka. Requires Docker/Testcontainers and is
 * therefore skipped when {@code -DskipDockerTests=true} is set.
 */
@Tag("browser")
@Testcontainers
@DisabledIfSystemProperty(named = "skipDockerTests", matches = "true")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "management.server.port=",
        "app.kafka.default-topic=events.browser",
        "app.publishing.max-redeliveries=0",
        "app.ui.refresh-interval-ms=500"
})
@Timeout(value = 300, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Browser Test - real Kafka broker")
class RealBrokerBrowserTest {

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true");

    @LocalServerPort
    private int port;

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", KAFKA::getBootstrapServers);
    }

    @Test
    @DisplayName("Publishes through the dashboard UI and consumes the event from Kafka")
    void dashboardPublishesToRealBroker() {
        String topic = "events.browser";
        String marker = "BROWSER_E2E_" + System.nanoTime();
        try (Playwright playwright = Playwright.create();
             Browser browser = BrowserTestSupport.launch(playwright)) {
            Page page = browser.newPage();
            List<String> errors = BrowserTestSupport.collectErrors(page);
            String baseUrl = "http://localhost:" + port;

            BrowserTestSupport.login(page, baseUrl, "admin", "admin123");
            page.waitForURL("**/admin/dashboard");
            BrowserTestSupport.waitForDashboardRefresh(page);
            page.uncheck("#autoRefreshCheckbox");

            page.fill("#pubEventType", marker);
            page.fill("#pubTopic", topic);
            page.fill("#pubKey", "browser-e2e-key");
            page.fill("#pubPayload", "{\"marker\":\"" + marker + "\",\"source\":\"browser-e2e\"}");
            page.click("#btnPublish");
            page.locator("#publishAlert.alert-success").waitFor();
            assertThat(page.locator("#publishAlert").textContent())
                    .contains("Success!", topic);

            Properties consumerProperties = new Properties();
            consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "browser-e2e-" + System.nanoTime());
            consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
                consumer.subscribe(List.of(topic));
                AtomicReference<ConsumerRecord<String, String>> received = new AtomicReference<>();
                await().alias("browser-published event on topic " + topic)
                        .atMost(Duration.ofSeconds(30))
                        .pollInterval(Duration.ofMillis(500))
                        .untilAsserted(() -> {
                            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                            for (ConsumerRecord<String, String> record : records) {
                                if (record.value() != null && record.value().contains(marker)) {
                                    received.set(record);
                                    break;
                                }
                            }
                            assertThat(received.get())
                                    .as("event with marker %s in topic %s", marker, topic)
                                    .isNotNull();
                        });

                assertThat(received.get().value()).contains(marker).contains("browser-e2e");
                assertThat(received.get().key()).isEqualTo("browser-e2e-key");
            }

            BrowserTestSupport.assertCleanBrowserErrors(errors);
        }
    }
}
