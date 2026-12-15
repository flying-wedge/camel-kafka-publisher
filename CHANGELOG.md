# Changelog

## [Unreleased] - 2026-11-27

### Security

- Strict correlation-ID validation and DOM-only dashboard rendering (S1).
- Dedicated, network-restricted management port; health details hidden outside
  local development (S2).
- Local-only default credentials with startup validation (S3).
- Trusted-proxy-aware client identity with bounded rate-limit cache (S4).
- Chunked/chunk-agnostic request body limiting (S5).
- Split stateless machine API and session+CSRF browser API (S6).
- Login brute-force lockout, audit events and optional OIDC resource server (S7).
- Stable publish error codes; internal causes stay in logs (S8).
- Strict request validation, bounded metadata and null-batch rejection (S9).
- Bounded HTTP/event/topic metric cardinality (S10).
- Strict topic allowlist and no topic interpolation into endpoint URIs (S11).
- Swagger only in local/dev, stricter headers, external CSS, less sensitive
  logging (S12).
- Private vulnerability reporting through GitHub Security Advisories; no
  placeholder security mailbox.
- Production Kafka template defaults to SASL_SSL with SCRAM-SHA-512 instead of
  PLAIN.

### Reliability

- Circuit breaker, bounded bulkhead, batch budget and timeout alignment (A1).
- Durable DLQ fallback store, replay API and alerts (A2, A6/A7).
- Optional idempotency keys with a pluggable store (A3).
- Route-level health, cached connectivity and startup preflight (A4).
- Graceful shutdown aligned across JVM, Kafka, Kubernetes and ingress (A5).
- OpenTelemetry tracing profile, Prometheus alerts, Grafana dashboard (A6/A7).
- Kubernetes ingress host is an envsubst template with nginx cookie affinity
  for multi-replica dashboard sessions; shared sessions remain an operator
  decision.

### Verification and supply chain

- Real-broker Testcontainers test can no longer silently skip in CI (V1).
- Deeper Checkstyle/PMD/SpotBugs/Javadoc, dependency analysis, RAT, Semgrep,
  IaC/container/shell lint and Playwright desktop/mobile coverage (V2, V4, V6).
- Playwright Chromium, WebKit and Firefox matrix plus a browser-driven
  real-Kafka publish test.
- OWASP ZAP baseline DAST and a scheduled PIT mutation-testing job for the
  security/config packages.
- Reproducible builds, pinned plugins/actions, Maven wrapper checksum,
  digest-pinned images, CycloneDX SBOM and vulnerability scans (V3, V6). The
  runtime image applies Ubuntu security updates and the pinned base digest was
  refreshed for CVE-2026-136270.
- Kubernetes ingress, probes, NetworkPolicy, ServiceMonitor, security context
  and priority class hardening.
- Apache-2.0 LICENSE/NOTICE and governance files.

### Dependencies

- Spring Boot 4.2.0, Apache Camel 4.23.0, springdoc 3.2.1,
  logstash-logback-encoder 9.0, Testcontainers 1.21.4, Spring Security 7.2,
  Tomcat 11.
