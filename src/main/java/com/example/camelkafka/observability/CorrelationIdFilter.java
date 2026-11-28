package com.example.camelkafka.observability;

import com.example.camelkafka.api.MdcKeys;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

/**
 * Establishes a correlation identifier for every HTTP request, propagates it
 * through SLF4J's MDC and records request telemetry.
 *
 * <p>An incoming {@code X-Correlation-ID} header is reused when it is safe and
 * non-blank. Otherwise a UUID is generated. The identifier is echoed on the
 * response and inherited by content written on the same request thread, which
 * includes Camel log statements when Camel MDC propagation is enabled.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CorrelationIdFilter extends OncePerRequestFilter {

    /** Request and response header carrying the correlation identifier. */
    public static final String CORRELATION_ID_HEADER = "X-Correlation-ID";

    /** SLF4J MDC key used for the correlation identifier. */
    public static final String MDC_CORRELATION_ID = MdcKeys.CORRELATION_ID;

    /** SLF4J MDC key used for the HTTP method. */
    public static final String MDC_HTTP_METHOD = MdcKeys.HTTP_METHOD;

    /** SLF4J MDC key used for the request path. */
    public static final String MDC_HTTP_PATH = MdcKeys.HTTP_PATH;

    private static final Logger LOG = LoggerFactory.getLogger(CorrelationIdFilter.class);
    private static final int MAX_CORRELATION_ID_LENGTH = 128;

    private final ObservabilityMetrics observabilityMetrics;

    /**
     * Creates the filter.
     *
     * @param observabilityMetrics sink for request telemetry
     */
    public CorrelationIdFilter(ObservabilityMetrics observabilityMetrics) {
        this.observabilityMetrics = observabilityMetrics;
    }

    /**
     * Applies correlation and telemetry around the remaining filter chain.
     *
     * @param request current HTTP request
     * @param response current HTTP response
     * @param filterChain remaining filter chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when writing the response fails
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String correlationId = resolveCorrelationId(request);
        String method = request.getMethod();
        String path = request.getRequestURI();

        MDC.put(MDC_CORRELATION_ID, correlationId);
        MDC.put(MDC_HTTP_METHOD, method);
        MDC.put(MDC_HTTP_PATH, path);
        response.setHeader(CORRELATION_ID_HEADER, correlationId);

        long startNanos = System.nanoTime();
        int status = HttpServletResponse.SC_INTERNAL_SERVER_ERROR;
        try {
            filterChain.doFilter(request, response);
            status = response.getStatus();
        } catch (ServletException | IOException ex) {
            LOG.error("http_request_failed method={} path={} correlationId={}",
                    method, path, correlationId, ex);
            throw ex;
        } finally {
            long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
            observabilityMetrics.record(method, path, status, durationMs);

            if (status >= 400) {
                LOG.warn("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            } else if ("GET".equalsIgnoreCase(method)) {
                LOG.debug("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            } else {
                LOG.info("http_request_completed method={} path={} status={} durationMs={} correlationId={}",
                        method, path, status, durationMs, correlationId);
            }

            MDC.remove(MDC_CORRELATION_ID);
            MDC.remove(MDC_HTTP_METHOD);
            MDC.remove(MDC_HTTP_PATH);
        }
    }

    private String resolveCorrelationId(HttpServletRequest request) {
        String candidate = request.getHeader(CORRELATION_ID_HEADER);
        if (StringUtils.hasText(candidate)
                && candidate.length() <= MAX_CORRELATION_ID_LENGTH
                && candidate.chars().noneMatch(Character::isISOControl)) {
            return candidate.trim();
        }
        return UUID.randomUUID().toString();
    }
}
