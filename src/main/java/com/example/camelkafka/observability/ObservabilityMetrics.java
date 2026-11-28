package com.example.camelkafka.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Records HTTP request telemetry for every servlet request.
 *
 * <p>The metrics are deliberately independent of Spring's built-in observation
 * metrics so they can be read back cheaply by the observability endpoint. They
 * are exported to Prometheus through the configured Micrometer registry.</p>
 */
@Component
public class ObservabilityMetrics {

    /** Name of the counter tracking each HTTP request, tagged by method, URI and status. */
    public static final String REQUESTS_TOTAL = "http.requests.total";

    /** Name of the timer tracking HTTP request latency, tagged by method and URI. */
    public static final String REQUESTS_DURATION = "http.requests.duration";

    /** Name of the counter tracking HTTP responses with a server error status. */
    public static final String REQUESTS_ERRORS = "http.requests.errors";

    private final MeterRegistry meterRegistry;
    private final Counter errorCounter;

    /**
     * Creates the metric definitions.
     *
     * @param meterRegistry registry that receives the meters
     */
    public ObservabilityMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.errorCounter = Counter.builder(REQUESTS_ERRORS)
                .description("HTTP requests completed with a 5xx status")
                .register(meterRegistry);
    }

    /**
     * Records one completed HTTP request.
     *
     * @param method HTTP method
     * @param uri request URI
     * @param status HTTP response status
     * @param durationMs request duration in milliseconds
     */
    public void record(String method, String uri, int status, long durationMs) {
        meterRegistry.counter(REQUESTS_TOTAL,
                        "method", method,
                        "uri", uri,
                        "status", String.valueOf(status))
                .increment();

        meterRegistry.timer(REQUESTS_DURATION, "method", method, "uri", uri)
                .record(Math.max(0L, durationMs), TimeUnit.MILLISECONDS);

        if (status >= 500) {
            errorCounter.increment();
        }
    }

    /**
     * Returns the total number of recorded requests across all tags.
     *
     * @return total request count
     */
    public long totalRequests() {
        double total = meterRegistry.find(REQUESTS_TOTAL).counters().stream()
                .mapToDouble(Counter::count)
                .sum();
        return Math.round(total);
    }

    /**
     * Returns the number of recorded server errors.
     *
     * @return 5xx response count
     */
    public long totalErrors() {
        return Math.round(errorCounter.count());
    }

    /**
     * Returns the average request latency across all timers.
     *
     * @return average latency in milliseconds, or {@code 0} when no samples exist
     */
    public double averageLatencyMs() {
        double totalTime = 0.0;
        long totalCount = 0L;
        for (Timer timer : meterRegistry.find(REQUESTS_DURATION).timers()) {
            totalTime += timer.totalTime(TimeUnit.MILLISECONDS);
            totalCount += timer.count();
        }
        return totalCount > 0 ? totalTime / totalCount : 0.0;
    }

    /**
     * Returns request counts grouped by HTTP response status.
     *
     * @return ordered map of status code to request count
     */
    public Map<String, Long> requestsByStatus() {
        Map<String, Long> counts = new LinkedHashMap<>();
        meterRegistry.find(REQUESTS_TOTAL).counters().forEach(counter -> {
            String status = counter.getId().getTag("status");
            if (status != null) {
                counts.merge(status, Math.round(counter.count()), Long::sum);
            }
        });
        return counts;
    }
}
