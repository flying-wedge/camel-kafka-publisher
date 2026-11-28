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

package com.example.camelkafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Bootstraps the Camel Kafka publisher application.
 *
 * <p>The application exposes a secured REST publishing API, an administrative
 * observability dashboard, Actuator endpoints and Prometheus metrics. It is
 * intended to run as a stateless middleware service in front of Apache Kafka.</p>
 */
@SpringBootApplication
public class CamelKafkaApplication {

    private static final Logger LOG = LoggerFactory.getLogger(CamelKafkaApplication.class);

    /**
     * Creates the application bootstrap class.
     */
    public CamelKafkaApplication() {
        // Spring Boot instantiates configuration through the application context.
    }

    /**
     * Starts the Spring Boot application.
     *
     * @param args command-line arguments forwarded to Spring Boot
     */
    public static void main(String[] args) {
        LOG.info("application_starting application={}", CamelKafkaApplication.class.getSimpleName());
        SpringApplication.run(CamelKafkaApplication.class, args);
    }
}
