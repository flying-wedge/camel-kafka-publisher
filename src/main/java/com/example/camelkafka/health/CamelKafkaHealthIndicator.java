package com.example.camelkafka.health;

import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.config.KafkaCamelConfig;
import org.apache.camel.CamelContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * Reports Camel and Kafka readiness through the Actuator health endpoint.
 *
 * <p>The indicator is registered as {@code camelKafka}, so its details appear
 * under {@code /actuator/health} and contribute to Kubernetes readiness
 * probes enabled in {@code application.yml}.</p>
 */
@Component("camelKafka")
public class CamelKafkaHealthIndicator implements HealthIndicator {

    /** Detail key for the Camel context status. */
    public static final String DETAIL_CAMEL_STATUS = "camelStatus";

    /** Detail key for the number of Camel routes. */
    public static final String DETAIL_CAMEL_ROUTES = "camelRoutes";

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
     * Evaluates Camel and Kafka configuration health.
     *
     * @return health state with Camel and broker details
     */
    @Override
    public Health health() {
        try {
            boolean camelStarted = camelContext.isStarted();
            boolean kafkaConfigured = StringUtils.hasText(kafkaCamelConfig.getKafkaBrokers());
            Health.Builder builder = camelStarted && kafkaConfigured ? Health.up() : Health.down();

            Health health = builder
                    .withDetail(DETAIL_CAMEL_STATUS, camelContext.getStatus().name())
                    .withDetail(DETAIL_CAMEL_ROUTES, camelContext.getRoutes().size())
                    .withDetail(DETAIL_KAFKA_BROKERS, kafkaCamelConfig.getKafkaBrokers())
                    .withDetail(DETAIL_DEFAULT_TOPIC, kafkaCamelConfig.getDefaultTopic())
                    .build();

            if (!camelStarted || !kafkaConfigured) {
                LOG.warn("health_check_degraded camelStarted={} kafkaConfigured={}",
                        camelStarted, kafkaConfigured);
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
