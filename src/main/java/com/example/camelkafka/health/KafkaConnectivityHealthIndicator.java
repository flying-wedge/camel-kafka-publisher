package com.example.camelkafka.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Readiness health indicator that verifies Kafka metadata is reachable.
 *
 * <p>The Camel indicator verifies the context and configuration. This indicator
 * adds an actual {@code describeCluster} call so a pod is not marked ready when
 * the broker is unavailable.</p>
 */
@Component("kafkaConnectivity")
public class KafkaConnectivityHealthIndicator implements HealthIndicator {

    /** Health detail key carrying the Kafka cluster id. */
    public static final String DETAIL_CLUSTER_ID = "clusterId";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaConnectivityHealthIndicator.class);

    private final AdminClient adminClient;
    private final long timeoutMs;

    /**
     * Creates the Kafka connectivity indicator.
     *
     * @param adminClient Kafka admin client
     * @param timeoutMs maximum time to wait for cluster metadata
     */
    public KafkaConnectivityHealthIndicator(AdminClient adminClient,
                                            @Value("${app.kafka.health-timeout-ms:3000}") long timeoutMs) {
        this.adminClient = adminClient;
        this.timeoutMs = timeoutMs;
    }

    /**
     * Checks Kafka cluster metadata availability.
     *
     * @return health state with cluster id on success
     */
    @Override
    public Health health() {
        try {
            String clusterId = adminClient
                    .describeCluster(new DescribeClusterOptions().timeoutMs((int) timeoutMs))
                    .clusterId()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
            return Health.up().withDetail(DETAIL_CLUSTER_ID, clusterId).build();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            LOG.warn("kafka_health_check_interrupted");
            return Health.down(ex).build();
        } catch (Exception ex) {
            LOG.warn("kafka_health_check_failed reason={}", ex.getMessage());
            return Health.down(ex).build();
        }
    }
}
