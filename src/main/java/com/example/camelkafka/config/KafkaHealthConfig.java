package com.example.camelkafka.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Creates the shared Kafka {@link AdminClient} used by readiness health checks.
 */
@Configuration
public class KafkaHealthConfig {

    /** Request timeout for admin operations used by health checks. */
    public static final int ADMIN_REQUEST_TIMEOUT_MS = 3000;

    private static final String PROPERTY_SEPARATOR = ".";

    /**
     * Creates the Kafka health configuration.
     */
    public KafkaHealthConfig() {
        // Beans are defined below.
    }

    /**
     * Creates the Kafka admin client using the security-related properties of
     * the Camel producer, including SASL/TLS settings.
     *
     * <p>Only {@code security.*}, {@code sasl.*} and {@code ssl.*} entries are
     * forwarded. Producer tuning such as compression or batching is irrelevant
     * to the admin client and would otherwise be reported as an unknown config
     * on every health check.</p>
     *
     * @param kafkaCamelConfig Kafka connection configuration
     * @param environment Spring environment containing Camel Kafka properties
     * @return admin client closed when the application context shuts down
     */
    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient(KafkaCamelConfig kafkaCamelConfig, Environment environment) {
        Map<String, String> camelProperties = Binder.get(environment)
                .bind("camel.component.kafka.additional-properties",
                        Bindable.mapOf(String.class, String.class))
                .orElse(Map.of());

        Map<String, Object> properties = new HashMap<>(securityProperties(camelProperties));
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaCamelConfig.getKafkaBrokers());
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, ADMIN_REQUEST_TIMEOUT_MS);
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, ADMIN_REQUEST_TIMEOUT_MS);
        return AdminClient.create(properties);
    }

    /**
     * Keeps only the Kafka client properties that affect transport security.
     *
     * @param camelProperties producer properties from the Camel Kafka component
     * @return security-related properties, preserving their original keys
     */
    static Map<String, String> securityProperties(Map<String, String> camelProperties) {
        Map<String, String> security = new HashMap<>();
        camelProperties.forEach((key, value) -> {
            String normalized = key.toLowerCase(Locale.ROOT);
            int separator = normalized.indexOf(PROPERTY_SEPARATOR);
            String prefix = separator > 0 ? normalized.substring(0, separator) : normalized;
            if ("security".equals(prefix) || "sasl".equals(prefix) || "ssl".equals(prefix)) {
                security.put(key, value);
            }
        });
        return security;
    }
}
