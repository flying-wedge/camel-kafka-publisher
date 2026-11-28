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
