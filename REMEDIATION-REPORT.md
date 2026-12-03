# Security and reliability remediation report

Baseline: `6d01f7a baseline before audit remediation`
Remediation commit: `2b20c5c Harden service and upgrade to Spring Boot 4.2 / Camel 4.23`
Date: 2026-11-27

## Result

All P0/P1 audit findings were remediated in code, tests, configuration and
delivery automation. The final tree builds on Java 21 and Java 27 with no
quality-gate findings.

| Gate | Result |
| :--- | :--- |
| `./mvnw clean verify` (Temurin 21.0.7) | BUILD SUCCESS, 340+ tests, 0 failures/errors/skips |
| `./mvnw clean verify` (OpenJDK 27.0.1) | BUILD SUCCESS, 340+ tests, 0 failures/errors/skips |
| JaCoCo bundle, line | 2014/2058 = 97.86% (gate 80%) |
| JaCoCo bundle, branch | 511/574 = 89.02% (gate 80%) |
| JaCoCo per class | 59/59 classes pass the 80% line and branch gates |
| Checkstyle / PMD / SpotBugs / Javadoc | 0 findings |
| Apache RAT | 0 findings |
| `dependency:analyze` | 0 used-undeclared / unused-declared findings |
| Real-broker Testcontainers test | Runs in `verify` (5.45 s), not skipped |
| Compose smoke test | Passed (readiness, publish/consume, Prometheus scrape) |
| Broker-outage chaos test | Passed (fast 503, circuit opens, recovery to 200) |
| Cleanup | Stack removed, ports 8080/8081/9090/9092/9093/9094 free |

Docker is required by default: `skipDockerTests` defaults to `false`, CI passes
it explicitly, and `-DskipDockerTests=true` is a deliberate local opt-out. A
missing Docker daemon therefore fails the build instead of silently skipping
the only real-broker test.

## Security findings

### S1 - Correlation ID injection and unsafe dashboard rendering

- Correlation IDs are validated against `^[A-Za-z0-9._:-]{1,128}$`; invalid
  values are replaced before they reach logs, metrics or responses.
- Dashboard values are inserted with `textContent` and DOM APIs. No `innerHTML`
  or string-built markup remains.
- Evidence: `CorrelationIdFilterTest`, `CorrelationIdFilter`,
  `dashboard.html`; CSP and DOM behaviour are covered by integration and
  Playwright tests.

### S2 - Over-exposed actuator and health details

- Actuator moved to a dedicated management port (`8081`). The public ingress
  routes only application paths, never `/actuator/**`.
- Health details and OpenAPI are hidden outside local development.
- Kubernetes adds a NetworkPolicy and separate Service ports; Compose publishes
  the management port on loopback only.
- Evidence: `ManagementEndpointIntegrationTest`,
  `application.yml`/`application-prod.yml`, ingress and NetworkPolicy
  manifests.

### S3 - Default credentials usable outside development

- Default `admin/admin123` and `user/user123` now exist only in the `local`
  profile, which must be activated explicitly (`SPRING_PROFILES_ACTIVE=local`
  or `-Dspring-boot.run.profiles=local`); a bare run fails closed.
- `SecurityStartupValidator` rejects blank, default or shorter-than-12-character
  passwords in every non-local profile, including when secrets are absent, and
  refuses to collapse management endpoints onto the application port.
- Evidence: `SecurityStartupValidatorTest`, `AuthenticationEdgeCasesTest`,
  `application-local.yml`.

### S4 - Spoofable client identity and unbounded rate-limit state

- `ClientIpResolver` uses the rightmost untrusted `X-Forwarded-For` hop and a
  configurable trusted-proxy list; it does not trust the leftmost value.
- The rate-limit cache is bounded and expires entries.
- Evidence: `ClientIpResolverTest`, `RequestProtectionFilterTest`,
  `SecurityHardeningProperties`.

### S5 - Request body limit bypass with chunked uploads

- `SizeLimitingRequestWrapper` counts bytes while reading, so limits apply to
  chunked and unknown-length requests, not only to `Content-Length`.
- Oversized requests fail with the stable payload-too-large error.
- Evidence: `SizeLimitingRequestWrapperTest`, `RequestProtectionFilterTest`.

### S6 - CSRF/session semantics mixed with the machine API

- `/api/**` is a stateless Basic/OIDC chain with CSRF disabled.
- `/admin/api/**` is a separate session chain that requires a CSRF token.
- The dashboard obtains tokens from meta tags; the browser never calls the
  machine API with session cookies.
- Evidence: `SecurityConfig`, `SecurityConfigTest`,
  `AdminSecurityIntegrationTest`.

### S7 - No brute-force protection or federated identity option

- Per-username and per-address failure windows, lockout and `Retry-After` are
  implemented in `LoginAttemptService` / `LoginThrottleFilter`.
- Login success/failure and lockout emit audit events.
- Optional OIDC resource-server support is available behind configuration.
- Evidence: `LoginAttemptServiceTest`, `LoginThrottleFilterTest`,
  `SecurityConfigTest`.

### S8 - Internal exception detail leaked to clients

- Publish failures return stable `PublishErrorCode` values and generic
  messages. Causes and stack traces remain in logs with the correlation ID.
- Evidence: `PublishErrorCode`, `GlobalExceptionHandlerTest`,
  `EventPublisherServiceTest`.

### S9 - Weak request validation

- Event type, topic, key, source, metadata, idempotency key and payload are
  bounded and patterned. Metadata is a string map with entry/value limits.
- Null batch elements are rejected with 400 instead of causing a partial or
  server error.
- Evidence: `PublishValidationIntegrationTest`, `EventPublishingControllerTest`.

### S10 - Unbounded metric cardinality

- HTTP labels use the handler pattern or a fixed bucket.
- Event/topic distributions are capped at 50 keys plus `__other__`; recent
  history is bounded.
- Evidence: `MetricsCardinalityTest`, `ObservabilityMetricsTest`.

### S11 - Topic injection into the Kafka endpoint URI

- A strict topic allowlist (`^[A-Za-z0-9._-]{1,249}$`) is enforced.
- Publishing uses a fixed endpoint and sets `KafkaConstants.OVERRIDE_TOPIC`;
  the topic is never interpolated into a `toD`/`kafka:` URI.
- Dotted Kafka client options are YAML-bracketed so Spring Boot cannot bind
  them as nested keys.
- Evidence: `KafkaProducerRoute`, `DeploymentConfigurationTest`
  (`kafkaAdditionalPropertiesBind`).

### S12 - Browser and documentation hardening

- Swagger/OpenAPI are disabled outside local/dev.
- CSP uses a per-request nonce, removes `style-src 'unsafe-inline'` and keeps
  styles in external CSS.
- Sensitive partition keys are no longer logged at INFO.
- Evidence: `CspNonceFilterTest`, `CspNonceModelAdviceTest`,
  `DashboardBrowserTest`, `login.html`.

## Reliability findings

### A1 - Unbounded failure propagation and timeout mismatch

- Circuit opens after 5 consecutive delivery failures.
- Semaphore bulkhead caps concurrent publishes at 16.
- Batch budget is 45 s; Kafka delivery timeout is 30 s and request timeout
  20 s, below the 55 s ingress timeout.
- `max.block.ms` is 10 s and default `maxRedeliveries` is 0.
- Evidence: `EventPublisherServiceTest`, `PublishingGuardTest`, chaos script.

### A2 - Lost messages when the DLQ endpoint is unavailable

- The DLQ route retries the configured endpoint, then writes an hourly
  append-only fallback file. Admin endpoints list and replay entries.
- Prometheus alerts cover fallback use and data loss.
- Evidence: `DeadLetterServiceTest`, `DlqFallbackRouteCamelTest`.

### A3 - Duplicate delivery on client retries

- Optional `idempotencyKey` with a pluggable `IdempotencyStore`.
- Default in-memory store is bounded and TTL-based; duplicates are suppressed
  within one instance. Exactly-once is not claimed.
- Evidence: `IdempotencyStoreTest`, `EventPublisherServiceTest`.

### A4 - Health did not represent route and broker state

- Readiness checks Camel route status, caches Kafka connectivity for a short
  TTL, and an optional startup preflight verifies topic/ACL access with the
  same typed client settings as the producer.
- Evidence: `KafkaStartupPreflightTest`,
  `KafkaConnectivityHealthIndicatorTest`, `CamelKafkaHealthIndicatorTest`.

### A5 - Shutdown could drop in-flight messages

- Spring drains for 35 s, Kafka delivery times out at 30 s, Kubernetes allows
  60 s with a 10 s `preStop`, and ingress timeouts are aligned.
- Evidence: `application.yml`, Deployment and ingress manifests,
  `DeploymentConfigurationTest`.

### A6/A7 - Missing tracing, alerting and operational dashboards

- OpenTelemetry tracing is available behind the `tracing` profile and is
  best-effort.
- Prometheus alert rules and a Grafana SLO dashboard are provided.
- Evidence: `application-tracing.yml`, `deploy/prometheus/alerts.yml`,
  `deploy/grafana/dashboard.json`, `deploy/kubernetes/*monitor.yaml`.

## Verification and delivery findings

### V1 - Real-broker test could silently skip

- CI runs `./mvnw -DskipDockerTests=false verify`; Docker absence fails the
  build. The test was observed running against Testcontainers Kafka.
- Evidence: `.github/workflows/ci.yml`,
  `KafkaTestcontainersIntegrationTest`.

### V2 - Shallow static analysis

- Checkstyle, PMD, SpotBugs, Javadoc, RAT and dependency analysis run in
  `verify` with `failOnViolation`/`failOnWarning`.
- Semgrep, CodeQL, shell/IaC/container lint and a Playwright test run in CI.
- Evidence: `pom.xml`, `config/`, `.semgrep.yml`,
  `scripts/lint-infra.sh`, CI jobs.

### V3 - Non-reproducible or unpinned build inputs

- Plugins and GitHub Actions are version/SHA pinned, the Maven wrapper
  distribution checksum is configured, container images are digest-pinned and
  the build timestamp is fixed.
- Evidence: `pom.xml`, `.mvn/wrapper/maven-wrapper.properties`, `Dockerfile`,
  `compose.yaml`, `.github/workflows/ci.yml`.

### V4 - Missing browser and infrastructure verification

- A Playwright dashboard test covers login, rendering and API interaction.
- IaC, shell, Compose and container configuration are linted.
- Evidence: `src/test/java/com/example/camelkafka/browser/`,
  `scripts/lint-infra.sh`, CI `browser` job.

### V5 - Coverage gates could be lowered or bypassed

- JaCoCo enforces at least 80% line and 80% branch for the bundle and for every
  class. Generated constant holders and `package-info` are excluded; no
  business class is excluded and no gate was lowered.
- Evidence: `pom.xml` `check-coverage`; measured 97.86% line and 89.02% branch.

### V6 - No SBOM or vulnerability scanning

- CycloneDX SBOM generation, OSV scanning, Trivy image scanning,
  dependency-check (`security-scan` profile) and CodeQL are configured.
- Evidence: `pom.xml`, CI jobs, `config/dependency-check-suppressions.xml`.

## Dependency upgrades

| Component | Before | After |
| :--- | :--- | :--- |
| Spring Boot | 3.3.5 | 4.2.0 |
| Apache Camel | 4.8 | 4.23.0 |
| springdoc-openapi | 2.6 | 3.2.1 |
| logstash-logback-encoder | 8.0 | 9.0 |
| Testcontainers | 1.21.3 | 1.21.4 |
| Spring Security | 6.x | 7.2 |
| Servlet container | Tomcat 10 | Tomcat 11 |

Boot 4 package moves were migrated (`health.contributor`,
`webmvc.test.autoconfigure`, `resttestclient`,
`test.context.bean.override.mockito.MockitoBean`, Camel `junit6`). Jackson 2
databind/core remains a compile dependency because logstash-logback-encoder
still references `com.fasterxml.jackson.core.JsonProcessingException` under
Boot 4/Jackson 3.

## Residual risks and required decisions

| Risk | Current mitigation | Decision needed |
| :--- | :--- | :--- |
| Idempotency is per replica | Pluggable store, bounded TTL default | Choose Redis/DB shared store before scaling out |
| DLQ fallback is pod-local | Hourly append-only file, alerts, replay API | Choose PVC or object store for cross-pod durability |
| Rate limit and lockout are per instance | Ingress limits plus local lockout | Choose shared lockout store or gateway-global limits |
| OIDC is optional and disabled | Configuration and tests in place | Provide issuer/JWK settings if OIDC is required |
| No Schema Registry/Avro/Protobuf | JSON envelopes only | Decide whether schema enforcement is in scope |
| Management port has no authentication | Separate port, NetworkPolicy, no ingress route | Add Basic/mTLS at the monitoring layer if required |
| Image repository/digests are examples | Digest-pinned placeholders | Set the real registry, image names and digests |
| Secrets are environment/file based | Startup validation, example secret | Choose External Secrets/Sealed Secrets/Vault |

## Open observations (not P0/P1)

These items are documented in the generated technical documentation and should
be closed or explicitly accepted before a production release:

- ~~`camel_kafka_publish_duration_seconds` exports only `_count`, `_sum` and
  `_max` while the Grafana percentile panels and the P95 alert use
  `histogram_quantile` over `_bucket`.~~ Resolved: the publish `Timer` now enables
  `publishPercentileHistogram()`.
- ~~The alert named `CamelKafkaCircuitOpen` measures login failures, not the
  publishing circuit.~~ Resolved: the publishing alert is
  `CamelKafkaPublishingCircuitOpen`.
- ~~A `ServiceMonitor` and a `PodMonitor` select the same management
  endpoint.~~ Resolved: `podmonitor.yaml` is no longer part of
  `kustomization.yaml`.
- ~~The Deployment's `checksum/config` annotation is a placeholder.~~ Resolved:
  kustomize's `configMapGenerator` applies a content-hash suffix.
- Security audit events go to stdout; retention depends on the log platform.
- OIDC protects the machine API only; the dashboard still uses the local user
  store and has no OIDC browser login flow.
- `TRUSTED_PROXY_RANGES` (application) and `TRUSTED_PROXY_REGEX` (Tomcat) must
  describe the same proxies; a mismatch changes redirect, cookie and
  rate-limit identity.
- `.env.example` does not list every supported variable; the configuration
  appendix and `application*.yml` are the complete reference.

## Governance added

- `.gitignore`, Apache-2.0 `LICENSE`, `NOTICE`, `SECURITY.md`,
  `CONTRIBUTING.md`, `CODEOWNERS`, `CHANGELOG.md`.
- `docs/ARCHITECTURE.md`, `docs/RUNBOOK.md`, `deploy/README.md`.
- Kubernetes manifests, Prometheus rules, Grafana dashboard, hardened
  `Dockerfile` and `compose.yaml`.
- CI workflows for verification, security, IaC, browser, CodeQL, container and
  smoke checks.
