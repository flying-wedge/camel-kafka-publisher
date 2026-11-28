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

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;
import java.util.Map;

/**
 * Point-in-time snapshot of application, JVM, Camel and messaging telemetry.
 *
 * <p>Snapshots are produced by {@link ObservabilityService} for the admin
 * dashboard and the observability REST API. Field names are part of the JSON
 * contract consumed by the dashboard JavaScript.</p>
 */
@Schema(name = "ObservabilitySnapshot", description = "Runtime, JVM, HTTP and messaging telemetry snapshot")
public class ObservabilitySnapshot {

    /** Logical application name. */
    @Schema(description = "Application name", example = "camel-kafka-publisher")
    private String application;

    /** Application build version. */
    @Schema(description = "Build version", example = "1.0.0-SNAPSHOT")
    private String version;

    /** Deployment environment label, for example {@code local} or {@code prod}. */
    @Schema(description = "Deployment environment label", example = "local")
    private String environment;

    /** Runtime Java version. */
    @Schema(description = "Runtime Java version", example = "21.0.7")
    private String javaVersion;

    /** Operating system name and version. */
    @Schema(description = "Operating system name and version", example = "Mac OS X 15.2")
    private String os;

    /** Host name serving the request. */
    @Schema(description = "Host name", example = "app-host-1")
    private String host;

    /** ISO-8601 timestamp at which the snapshot was captured. */
    @Schema(description = "Snapshot timestamp", example = "2026-11-27T19:00:00Z")
    private String timestamp;

    /** JVM uptime in seconds. */
    @Schema(description = "JVM uptime in seconds", example = "3600")
    private long uptimeSeconds;

    /** Number of processors available to the JVM. */
    @Schema(description = "Available processors", example = "8")
    private int availableProcessors;

    /** One-minute system load average, or a negative value when unavailable. */
    @Schema(description = "One-minute system load average", example = "0.75")
    private double systemLoadAverage;

    /** Heap memory currently used, in bytes. */
    @Schema(description = "Used heap memory in bytes", example = "209266664")
    private long heapUsedBytes;

    /** Heap memory currently committed, in bytes. */
    @Schema(description = "Committed heap memory in bytes", example = "268435456")
    private long heapCommittedBytes;

    /** Maximum heap memory, in bytes. */
    @Schema(description = "Maximum heap memory in bytes", example = "4294967296")
    private long heapMaxBytes;

    /** Non-heap memory currently used, in bytes. */
    @Schema(description = "Used non-heap memory in bytes", example = "77694976")
    private long nonHeapUsedBytes;

    /** Number of live JVM threads. */
    @Schema(description = "Live JVM threads", example = "22")
    private long liveThreads;

    /** Peak number of JVM threads since startup. */
    @Schema(description = "Peak JVM threads", example = "31")
    private long peakThreads;

    /** Total number of garbage collections. */
    @Schema(description = "Total garbage collections", example = "15")
    private long garbageCollections;

    /** Total time spent in garbage collection, in milliseconds. */
    @Schema(description = "Total garbage collection time in milliseconds", example = "25")
    private long garbageCollectionTimeMs;

    /** Total HTTP requests recorded since startup. */
    @Schema(description = "Recorded HTTP requests", example = "128")
    private long httpRequestsTotal;

    /** HTTP requests that completed with a 5xx status. */
    @Schema(description = "HTTP responses with a 5xx status", example = "0")
    private long httpErrorsTotal;

    /** Average HTTP request latency in milliseconds. */
    @Schema(description = "Average HTTP latency in milliseconds", example = "12.5")
    private double httpAverageLatencyMs;

    /** HTTP request counts grouped by response status. */
    @Schema(description = "HTTP request counts grouped by response status",
            example = "{\"200\": 120, \"404\": 8}")
    private Map<String, Long> httpRequestsByStatus;

    /** Total messages processed by the Camel route. */
    @Schema(description = "Messages processed by the Camel route", example = "42")
    private long messagesProcessed;

    /** Messages successfully delivered to Kafka. */
    @Schema(description = "Messages successfully delivered to Kafka", example = "40")
    private long messagesSucceeded;

    /** Messages that failed delivery. */
    @Schema(description = "Messages that failed delivery", example = "2")
    private long messagesFailed;

    /** Message success rate as a percentage. */
    @Schema(description = "Message success rate in percent", example = "95.24")
    private double messageSuccessRatePercent;

    /** Camel context status, for example {@code Started}. */
    @Schema(description = "Camel context status", example = "Started")
    private String camelStatus;

    /** Number of routes registered in the Camel context. */
    @Schema(description = "Registered Camel routes", example = "2")
    private int camelRoutes;

    /** Configured Kafka bootstrap brokers. */
    @Schema(description = "Configured Kafka bootstrap brokers", example = "localhost:9092")
    private String kafkaBrokers;

    /** Configured default Kafka topic. */
    @Schema(description = "Configured default Kafka topic", example = "events.general")
    private String defaultTopic;

    /** Per-component health entries rendered by the dashboard. */
    @Schema(description = "Per-component health entries")
    private List<ComponentStatus> components;

    /**
     * Creates an empty snapshot for Jackson and tests.
     */
    public ObservabilitySnapshot() {
    }

    /**
     * Returns the application name.
     *
     * @return application name
     */
    public String getApplication() {
        return application;
    }

    /**
     * Sets the application name.
     *
     * @param application application name
     */
    public void setApplication(String application) {
        this.application = application;
    }

    /**
     * Returns the application version.
     *
     * @return build version
     */
    public String getVersion() {
        return version;
    }

    /**
     * Sets the application version.
     *
     * @param version build version
     */
    public void setVersion(String version) {
        this.version = version;
    }

    /**
     * Returns the deployment environment label.
     *
     * @return environment label
     */
    public String getEnvironment() {
        return environment;
    }

    /**
     * Sets the deployment environment label.
     *
     * @param environment environment label
     */
    public void setEnvironment(String environment) {
        this.environment = environment;
    }

    /**
     * Returns the runtime Java version.
     *
     * @return Java version
     */
    public String getJavaVersion() {
        return javaVersion;
    }

    /**
     * Sets the runtime Java version.
     *
     * @param javaVersion Java version
     */
    public void setJavaVersion(String javaVersion) {
        this.javaVersion = javaVersion;
    }

    /**
     * Returns the operating system description.
     *
     * @return operating system name and version
     */
    public String getOs() {
        return os;
    }

    /**
     * Sets the operating system description.
     *
     * @param os operating system name and version
     */
    public void setOs(String os) {
        this.os = os;
    }

    /**
     * Returns the serving host name.
     *
     * @return host name
     */
    public String getHost() {
        return host;
    }

    /**
     * Sets the serving host name.
     *
     * @param host host name
     */
    public void setHost(String host) {
        this.host = host;
    }

    /**
     * Returns the snapshot timestamp.
     *
     * @return ISO-8601 timestamp
     */
    public String getTimestamp() {
        return timestamp;
    }

    /**
     * Sets the snapshot timestamp.
     *
     * @param timestamp ISO-8601 timestamp
     */
    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Returns the JVM uptime.
     *
     * @return uptime in seconds
     */
    public long getUptimeSeconds() {
        return uptimeSeconds;
    }

    /**
     * Sets the JVM uptime.
     *
     * @param uptimeSeconds uptime in seconds
     */
    public void setUptimeSeconds(long uptimeSeconds) {
        this.uptimeSeconds = uptimeSeconds;
    }

    /**
     * Returns the number of available processors.
     *
     * @return processor count
     */
    public int getAvailableProcessors() {
        return availableProcessors;
    }

    /**
     * Sets the number of available processors.
     *
     * @param availableProcessors processor count
     */
    public void setAvailableProcessors(int availableProcessors) {
        this.availableProcessors = availableProcessors;
    }

    /**
     * Returns the one-minute system load average.
     *
     * @return load average, or a negative value when unavailable
     */
    public double getSystemLoadAverage() {
        return systemLoadAverage;
    }

    /**
     * Sets the one-minute system load average.
     *
     * @param systemLoadAverage load average
     */
    public void setSystemLoadAverage(double systemLoadAverage) {
        this.systemLoadAverage = systemLoadAverage;
    }

    /**
     * Returns used heap memory.
     *
     * @return used heap bytes
     */
    public long getHeapUsedBytes() {
        return heapUsedBytes;
    }

    /**
     * Sets used heap memory.
     *
     * @param heapUsedBytes used heap bytes
     */
    public void setHeapUsedBytes(long heapUsedBytes) {
        this.heapUsedBytes = heapUsedBytes;
    }

    /**
     * Returns committed heap memory.
     *
     * @return committed heap bytes
     */
    public long getHeapCommittedBytes() {
        return heapCommittedBytes;
    }

    /**
     * Sets committed heap memory.
     *
     * @param heapCommittedBytes committed heap bytes
     */
    public void setHeapCommittedBytes(long heapCommittedBytes) {
        this.heapCommittedBytes = heapCommittedBytes;
    }

    /**
     * Returns maximum heap memory.
     *
     * @return maximum heap bytes
     */
    public long getHeapMaxBytes() {
        return heapMaxBytes;
    }

    /**
     * Sets maximum heap memory.
     *
     * @param heapMaxBytes maximum heap bytes
     */
    public void setHeapMaxBytes(long heapMaxBytes) {
        this.heapMaxBytes = heapMaxBytes;
    }

    /**
     * Returns used non-heap memory.
     *
     * @return used non-heap bytes
     */
    public long getNonHeapUsedBytes() {
        return nonHeapUsedBytes;
    }

    /**
     * Sets used non-heap memory.
     *
     * @param nonHeapUsedBytes used non-heap bytes
     */
    public void setNonHeapUsedBytes(long nonHeapUsedBytes) {
        this.nonHeapUsedBytes = nonHeapUsedBytes;
    }

    /**
     * Returns the number of live threads.
     *
     * @return live thread count
     */
    public long getLiveThreads() {
        return liveThreads;
    }

    /**
     * Sets the number of live threads.
     *
     * @param liveThreads live thread count
     */
    public void setLiveThreads(long liveThreads) {
        this.liveThreads = liveThreads;
    }

    /**
     * Returns the peak thread count.
     *
     * @return peak thread count
     */
    public long getPeakThreads() {
        return peakThreads;
    }

    /**
     * Sets the peak thread count.
     *
     * @param peakThreads peak thread count
     */
    public void setPeakThreads(long peakThreads) {
        this.peakThreads = peakThreads;
    }

    /**
     * Returns the total garbage collection count.
     *
     * @return collection count
     */
    public long getGarbageCollections() {
        return garbageCollections;
    }

    /**
     * Sets the total garbage collection count.
     *
     * @param garbageCollections collection count
     */
    public void setGarbageCollections(long garbageCollections) {
        this.garbageCollections = garbageCollections;
    }

    /**
     * Returns the total garbage collection time.
     *
     * @return collection time in milliseconds
     */
    public long getGarbageCollectionTimeMs() {
        return garbageCollectionTimeMs;
    }

    /**
     * Sets the total garbage collection time.
     *
     * @param garbageCollectionTimeMs collection time in milliseconds
     */
    public void setGarbageCollectionTimeMs(long garbageCollectionTimeMs) {
        this.garbageCollectionTimeMs = garbageCollectionTimeMs;
    }

    /**
     * Returns the total number of recorded HTTP requests.
     *
     * @return request count
     */
    public long getHttpRequestsTotal() {
        return httpRequestsTotal;
    }

    /**
     * Sets the total number of recorded HTTP requests.
     *
     * @param httpRequestsTotal request count
     */
    public void setHttpRequestsTotal(long httpRequestsTotal) {
        this.httpRequestsTotal = httpRequestsTotal;
    }

    /**
     * Returns the number of HTTP server errors.
     *
     * @return 5xx response count
     */
    public long getHttpErrorsTotal() {
        return httpErrorsTotal;
    }

    /**
     * Sets the number of HTTP server errors.
     *
     * @param httpErrorsTotal 5xx response count
     */
    public void setHttpErrorsTotal(long httpErrorsTotal) {
        this.httpErrorsTotal = httpErrorsTotal;
    }

    /**
     * Returns the average HTTP latency.
     *
     * @return average latency in milliseconds
     */
    public double getHttpAverageLatencyMs() {
        return httpAverageLatencyMs;
    }

    /**
     * Sets the average HTTP latency.
     *
     * @param httpAverageLatencyMs average latency in milliseconds
     */
    public void setHttpAverageLatencyMs(double httpAverageLatencyMs) {
        this.httpAverageLatencyMs = httpAverageLatencyMs;
    }

    /**
     * Returns request counts grouped by HTTP status.
     *
     * @return map of status code to count
     */
    public Map<String, Long> getHttpRequestsByStatus() {
        return httpRequestsByStatus;
    }

    /**
     * Sets request counts grouped by HTTP status.
     *
     * @param httpRequestsByStatus map of status code to count
     */
    public void setHttpRequestsByStatus(Map<String, Long> httpRequestsByStatus) {
        this.httpRequestsByStatus = httpRequestsByStatus;
    }

    /**
     * Returns the total number of processed messages.
     *
     * @return processed message count
     */
    public long getMessagesProcessed() {
        return messagesProcessed;
    }

    /**
     * Sets the total number of processed messages.
     *
     * @param messagesProcessed processed message count
     */
    public void setMessagesProcessed(long messagesProcessed) {
        this.messagesProcessed = messagesProcessed;
    }

    /**
     * Returns the number of successful message deliveries.
     *
     * @return succeeded message count
     */
    public long getMessagesSucceeded() {
        return messagesSucceeded;
    }

    /**
     * Sets the number of successful message deliveries.
     *
     * @param messagesSucceeded succeeded message count
     */
    public void setMessagesSucceeded(long messagesSucceeded) {
        this.messagesSucceeded = messagesSucceeded;
    }

    /**
     * Returns the number of failed message deliveries.
     *
     * @return failed message count
     */
    public long getMessagesFailed() {
        return messagesFailed;
    }

    /**
     * Sets the number of failed message deliveries.
     *
     * @param messagesFailed failed message count
     */
    public void setMessagesFailed(long messagesFailed) {
        this.messagesFailed = messagesFailed;
    }

    /**
     * Returns the message success rate.
     *
     * @return success rate in percent
     */
    public double getMessageSuccessRatePercent() {
        return messageSuccessRatePercent;
    }

    /**
     * Sets the message success rate.
     *
     * @param messageSuccessRatePercent success rate in percent
     */
    public void setMessageSuccessRatePercent(double messageSuccessRatePercent) {
        this.messageSuccessRatePercent = messageSuccessRatePercent;
    }

    /**
     * Returns the Camel context status.
     *
     * @return Camel status name
     */
    public String getCamelStatus() {
        return camelStatus;
    }

    /**
     * Sets the Camel context status.
     *
     * @param camelStatus Camel status name
     */
    public void setCamelStatus(String camelStatus) {
        this.camelStatus = camelStatus;
    }

    /**
     * Returns the number of Camel routes.
     *
     * @return route count
     */
    public int getCamelRoutes() {
        return camelRoutes;
    }

    /**
     * Sets the number of Camel routes.
     *
     * @param camelRoutes route count
     */
    public void setCamelRoutes(int camelRoutes) {
        this.camelRoutes = camelRoutes;
    }

    /**
     * Returns the configured Kafka brokers.
     *
     * @return comma-separated broker list
     */
    public String getKafkaBrokers() {
        return kafkaBrokers;
    }

    /**
     * Sets the configured Kafka brokers.
     *
     * @param kafkaBrokers comma-separated broker list
     */
    public void setKafkaBrokers(String kafkaBrokers) {
        this.kafkaBrokers = kafkaBrokers;
    }

    /**
     * Returns the configured default Kafka topic.
     *
     * @return default topic name
     */
    public String getDefaultTopic() {
        return defaultTopic;
    }

    /**
     * Sets the configured default Kafka topic.
     *
     * @param defaultTopic default topic name
     */
    public void setDefaultTopic(String defaultTopic) {
        this.defaultTopic = defaultTopic;
    }

    /**
     * Returns the per-component health entries.
     *
     * @return component status list
     */
    public List<ComponentStatus> getComponents() {
        return components;
    }

    /**
     * Sets the per-component health entries.
     *
     * @param components component status list
     */
    public void setComponents(List<ComponentStatus> components) {
        this.components = components;
    }
}
