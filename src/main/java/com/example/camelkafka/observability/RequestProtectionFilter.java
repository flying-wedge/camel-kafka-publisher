package com.example.camelkafka.observability;

import com.example.camelkafka.config.SecurityHardeningProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Applies request-size and per-instance rate limits at the HTTP edge.
 *
 * <p>This is a local safety net, not a replacement for an API gateway or
 * ingress rate limiter. Health probes are exempt so Kubernetes readiness does
 * not fail because of request throttling.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class RequestProtectionFilter extends OncePerRequestFilter {

    /** Response header carrying the configured per-minute limit. */
    public static final String RATE_LIMIT_HEADER = "X-RateLimit-Limit";

    /** Response header carrying the remaining requests in the current window. */
    public static final String RATE_LIMIT_REMAINING_HEADER = "X-RateLimit-Remaining";

    private static final Logger LOG = LoggerFactory.getLogger(RequestProtectionFilter.class);
    private static final long WINDOW_MS = 60_000L;

    /**
     * Upper bound on tracked client windows. Without it, a flood of unique
     * source addresses in a single window would grow the map without limit.
     */
    public static final int MAX_TRACKED_CLIENTS = 10_000;

    private final SecurityHardeningProperties properties;
    private final Map<String, ClientWindow> clients = new ConcurrentHashMap<>();

    /**
     * Creates the request-protection filter.
     *
     * @param properties externalized limits
     */
    public RequestProtectionFilter(SecurityHardeningProperties properties) {
        this.properties = properties;
    }

    /**
     * Enforces body-size and request-rate limits.
     *
     * @param request current request
     * @param response current response
     * @param filterChain downstream chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when writing the response fails
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        long contentLength = request.getContentLengthLong();
        if (contentLength > properties.getMaxRequestBytes()) {
            LOG.warn("request_rejected reason=payload_too_large contentLength={} limit={} path={}",
                    contentLength, properties.getMaxRequestBytes(), request.getRequestURI());
            response.sendError(HttpStatus.PAYLOAD_TOO_LARGE.value(), "Request body too large");
            return;
        }

        if (properties.isRateLimitEnabled() && !isExempt(request.getRequestURI())) {
            String client = resolveClient(request);
            ClientWindow window = currentWindow(client);
            int used = window.count.incrementAndGet();
            response.setHeader(RATE_LIMIT_HEADER, String.valueOf(properties.getMaxRequestsPerMinute()));
            response.setHeader(RATE_LIMIT_REMAINING_HEADER,
                    String.valueOf(Math.max(0, properties.getMaxRequestsPerMinute() - used)));

            if (used > properties.getMaxRequestsPerMinute()) {
                LOG.warn("request_rejected reason=rate_limit client={} path={}", client, request.getRequestURI());
                response.setHeader("Retry-After", "60");
                response.sendError(HttpStatus.TOO_MANY_REQUESTS.value(), "Rate limit exceeded");
                return;
            }

            if (clients.size() > MAX_TRACKED_CLIENTS) {
                evictStaleWindows();
                if (clients.size() > MAX_TRACKED_CLIENTS) {
                    // Fail open but bound memory: counters restart for all clients
                    // until the current window ends. Protected by an upstream
                    // gateway in production anyway.
                    LOG.warn("rate_limit_windows_reset tracked={} limit={}",
                            clients.size(), MAX_TRACKED_CLIENTS);
                    clients.clear();
                }
            }
        }

        filterChain.doFilter(request, response);
    }

    private String resolveClient(HttpServletRequest request) {
        String forwarded = request.getHeader("X-Forwarded-For");
        if (properties.isTrustForwardedFor() && forwarded != null && !forwarded.isBlank()) {
            return forwarded.split(",", 2)[0].trim();
        }
        return request.getRemoteAddr();
    }

    private ClientWindow currentWindow(String client) {
        long windowId = System.currentTimeMillis() / WINDOW_MS;
        return clients.compute(client, (key, existing) ->
                existing != null && existing.windowId == windowId ? existing : new ClientWindow(windowId));
    }

    private void evictStaleWindows() {
        long currentWindow = System.currentTimeMillis() / WINDOW_MS;
        clients.entrySet().removeIf(entry -> entry.getValue().windowId < currentWindow);
    }

    private boolean isExempt(String path) {
        return path.startsWith("/actuator/health");
    }

    private static final class ClientWindow {

        private final long windowId;
        private final AtomicInteger count = new AtomicInteger();

        private ClientWindow(long windowId) {
            this.windowId = windowId;
        }
    }
}
