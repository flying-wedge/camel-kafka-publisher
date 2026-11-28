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

package com.example.camelkafka.observability;

import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.config.ObservabilityProperties;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.service.MessageMetricsService;
import org.apache.camel.CamelContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.RuntimeMXBean;
import java.lang.management.ThreadMXBean;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Collects a consolidated observability snapshot for the admin API and UI.
 *
 * <p>The service reads live JVM telemetry from the platform MX beans, message
 * counters from {@link MessageMetricsService}, HTTP counters from
 * {@link ObservabilityMetrics} and Camel/Kafka configuration from the Spring
 * context. Collection is best-effort: failures in optional subsystems are
 * reflected as component states instead of failing the request.</p>
 */
@Service
public class ObservabilityService {

    /** Spring property containing the application name. */
    public static final String PROPERTY_APPLICATION_NAME = "spring.application.name";

    /** Spring property containing the build version. */
    public static final String PROPERTY_APP_VERSION = "app.version";

    /** Spring property containing the deployment environment label. */
    public static final String PROPERTY_APP_ENVIRONMENT = "app.environment";

    /** Fallback application name. */
    public static final String DEFAULT_APPLICATION = "camel-kafka-publisher";

    /** Fallback build version. */
    public static final String DEFAULT_VERSION = "1.0.0-SNAPSHOT";

    /** Fallback deployment environment label. */
    public static final String DEFAULT_ENVIRONMENT = "local";

    /** Component name for the Camel context. */
    public static final String COMPONENT_CAMEL = "camel";

    /** Component name for Kafka configuration. */
    public static final String COMPONENT_KAFKA = "kafka";

    /** Component name for the HTTP API. */
    public static final String COMPONENT_HTTP = "http";

    /** Component name for the JVM. */
    public static final String COMPONENT_JVM = "jvm";

    private static final Logger LOG = LoggerFactory.getLogger(ObservabilityService.class);

    /** Resolved once for the life of the JVM; never resolved per snapshot. */
    private static final String HOST_NAME = resolveHostOnce();

    private final Environment environment;
    private final CamelContext camelContext;
    private final KafkaCamelConfig kafkaCamelConfig;
    private final MessageMetricsService messageMetricsService;
    private final ObservabilityMetrics observabilityMetrics;

    private long snapshotCacheMs;

    private volatile ObservabilitySnapshot cachedSnapshot;
    private volatile long cachedAt;

    /**
     * Creates the service with default cache settings for direct construction.
     *
     * @param environment Spring environment used for application metadata
     * @param camelContext the running Camel context
     * @param kafkaCamelConfig Kafka configuration holder
     * @param messageMetricsService message processing metrics
     * @param observabilityMetrics HTTP request metrics
     */
    public ObservabilityService(Environment environment,
                                CamelContext camelContext,
                                KafkaCamelConfig kafkaCamelConfig,
                                MessageMetricsService messageMetricsService,
                                ObservabilityMetrics observabilityMetrics) {
        this(environment, camelContext, kafkaCamelConfig, messageMetricsService,
                observabilityMetrics, new ObservabilityProperties());
    }

    /**
     * Creates the service with externally configured cache settings.
     *
     * @param environment Spring environment used for application metadata
     * @param camelContext the running Camel context
     * @param kafkaCamelConfig Kafka configuration holder
     * @param messageMetricsService message processing metrics
     * @param observabilityMetrics HTTP request metrics
     * @param properties typed observability settings
     */
    @Autowired
    public ObservabilityService(Environment environment,
                                CamelContext camelContext,
                                KafkaCamelConfig kafkaCamelConfig,
                                MessageMetricsService messageMetricsService,
                                ObservabilityMetrics observabilityMetrics,
                                ObservabilityProperties properties) {
        this.environment = environment;
        this.camelContext = camelContext;
        this.kafkaCamelConfig = kafkaCamelConfig;
        this.messageMetricsService = messageMetricsService;
        this.observabilityMetrics = observabilityMetrics;
        this.snapshotCacheMs = properties.getSnapshotCacheMs();
    }

    /**
     * Captures a new observability snapshot.
     *
     * @return current runtime and messaging telemetry
     */
    public ObservabilitySnapshot snapshot() {
        long now = System.currentTimeMillis();
        ObservabilitySnapshot cached = cachedSnapshot;
        if (cached != null && snapshotCacheMs > 0 && now - cachedAt < snapshotCacheMs) {
            return cached;
        }

        synchronized (this) {
            now = System.currentTimeMillis();
            if (cachedSnapshot != null && snapshotCacheMs > 0 && now - cachedAt < snapshotCacheMs) {
                return cachedSnapshot;
            }

            ObservabilitySnapshot snapshot = buildSnapshot();
            cachedSnapshot = snapshot;
            cachedAt = now;
            return snapshot;
        }
    }

    private ObservabilitySnapshot buildSnapshot() {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setTimestamp(Instant.now().toString());
        snapshot.setApplication(environment.getProperty(PROPERTY_APPLICATION_NAME, DEFAULT_APPLICATION));
        snapshot.setVersion(environment.getProperty(PROPERTY_APP_VERSION, DEFAULT_VERSION));
        snapshot.setEnvironment(environmentLabel());
        snapshot.setJavaVersion(System.getProperty("java.version", "unknown"));
        snapshot.setOs(System.getProperty("os.name", "unknown") + " " + System.getProperty("os.version", ""));
        snapshot.setHost(HOST_NAME);
        snapshot.setAvailableProcessors(Runtime.getRuntime().availableProcessors());

        collectRuntime(snapshot);
        collectMemory(snapshot);
        collectThreadsAndGc(snapshot);
        collectHttp(snapshot);
        collectMessages(snapshot);
        collectCamel(snapshot);
        snapshot.setKafkaBrokers(kafkaCamelConfig.getKafkaBrokers());
        snapshot.setDefaultTopic(kafkaCamelConfig.getDefaultTopic());
        snapshot.setComponents(buildComponents(snapshot));

        LOG.debug("observability_snapshot_captured application={} camelStatus={} heapUsedBytes={} httpRequests={}",
                snapshot.getApplication(), snapshot.getCamelStatus(),
                snapshot.getHeapUsedBytes(), snapshot.getHttpRequestsTotal());
        return snapshot;
    }

    private String environmentLabel() {
        String base = environment.getProperty(PROPERTY_APP_ENVIRONMENT, DEFAULT_ENVIRONMENT);
        String[] profiles = environment.getActiveProfiles();
        if (profiles.length == 0) {
            return base;
        }
        return base + " (" + String.join(",", profiles) + ")";
    }

    private void collectRuntime(ObservabilitySnapshot snapshot) {
        RuntimeMXBean runtimeBean = ManagementFactory.getRuntimeMXBean();
        snapshot.setUptimeSeconds(runtimeBean.getUptime() / 1000L);
        snapshot.setSystemLoadAverage(ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage());
    }

    private void collectMemory(ObservabilitySnapshot snapshot) {
        MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
        snapshot.setHeapUsedBytes(memoryBean.getHeapMemoryUsage().getUsed());
        snapshot.setHeapCommittedBytes(memoryBean.getHeapMemoryUsage().getCommitted());
        snapshot.setHeapMaxBytes(memoryBean.getHeapMemoryUsage().getMax());
        snapshot.setNonHeapUsedBytes(memoryBean.getNonHeapMemoryUsage().getUsed());
    }

    private void collectThreadsAndGc(ObservabilitySnapshot snapshot) {
        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        snapshot.setLiveThreads(threadBean.getThreadCount());
        snapshot.setPeakThreads(threadBean.getPeakThreadCount());

        long collections = 0L;
        long collectionTime = 0L;
        for (GarbageCollectorMXBean gcBean : ManagementFactory.getGarbageCollectorMXBeans()) {
            collections += Math.max(0L, gcBean.getCollectionCount());
            collectionTime += Math.max(0L, gcBean.getCollectionTime());
        }
        snapshot.setGarbageCollections(collections);
        snapshot.setGarbageCollectionTimeMs(collectionTime);
    }

    private void collectHttp(ObservabilitySnapshot snapshot) {
        snapshot.setHttpRequestsTotal(observabilityMetrics.totalRequests());
        snapshot.setHttpErrorsTotal(observabilityMetrics.totalErrors());
        snapshot.setHttpAverageLatencyMs(Math.round(observabilityMetrics.averageLatencyMs() * 100.0) / 100.0);
        snapshot.setHttpRequestsByStatus(observabilityMetrics.requestsByStatus());
    }

    private void collectMessages(ObservabilitySnapshot snapshot) {
        DashboardMetrics metrics = messageMetricsService.getDashboardMetrics();
        snapshot.setMessagesProcessed(metrics.getTotalProcessed());
        snapshot.setMessagesSucceeded(metrics.getTotalSucceeded());
        snapshot.setMessagesFailed(metrics.getTotalFailed());
        snapshot.setMessageSuccessRatePercent(metrics.getSuccessRatePercent());
    }

    private void collectCamel(ObservabilitySnapshot snapshot) {
        try {
            snapshot.setCamelStatus(camelContext.getStatus().name());
            snapshot.setCamelRoutes(camelContext.getRoutes().size());
        } catch (RuntimeException ex) {
            snapshot.setCamelStatus(AppStatus.UNKNOWN);
            snapshot.setCamelRoutes(0);
            LOG.warn("camel_status_unavailable reason={}", ex.getMessage());
        }
    }

    private List<ComponentStatus> buildComponents(ObservabilitySnapshot snapshot) {
        List<ComponentStatus> components = new ArrayList<>();
        boolean camelUp = AppStatus.STARTED.equalsIgnoreCase(snapshot.getCamelStatus());
        components.add(new ComponentStatus(COMPONENT_CAMEL, camelUp ? AppStatus.UP : AppStatus.DOWN,
                "status=" + snapshot.getCamelStatus() + ", routes=" + snapshot.getCamelRoutes()));

        boolean kafkaConfigured = StringUtils.hasText(snapshot.getKafkaBrokers());
        components.add(new ComponentStatus(COMPONENT_KAFKA, kafkaConfigured ? AppStatus.UP : AppStatus.DOWN,
                "brokers=" + snapshot.getKafkaBrokers() + ", defaultTopic=" + snapshot.getDefaultTopic()));

        String httpStatus = snapshot.getHttpErrorsTotal() > 0 ? AppStatus.DEGRADED : AppStatus.UP;
        components.add(new ComponentStatus(COMPONENT_HTTP, httpStatus,
                "requests=" + snapshot.getHttpRequestsTotal() + ", errors=" + snapshot.getHttpErrorsTotal()));

        boolean heapAvailable = snapshot.getHeapMaxBytes() > 0;
        components.add(new ComponentStatus(COMPONENT_JVM, heapAvailable ? AppStatus.UP : AppStatus.DEGRADED,
                "heapUsedBytes=" + snapshot.getHeapUsedBytes() + ", liveThreads=" + snapshot.getLiveThreads()));

        return components;
    }

    /**
     * Resolves the local host name once at startup and caches it for the life of
     * the service. Name resolution can block, so it is never done per snapshot.
     *
     * @return resolved host name, or {@code unknown} when it cannot be determined
     */
    private static String resolveHostOnce() {
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return host == null || host.isBlank() ? "unknown" : host;
        } catch (UnknownHostException | SecurityException ex) {
            LOG.warn("observability_host_unavailable reason={}", ex.getMessage());
            return "unknown";
        }
    }
}
