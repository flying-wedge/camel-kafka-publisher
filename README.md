# Apache Camel ↔ Kafka Middleware Spring Boot Application

A production-ready Spring Boot 3 & Apache Camel 4 middleware service designed for routing and publishing events to Apache Kafka with enterprise telemetry, comprehensive security, and an interactive Admin Metrics Dashboard.

---

## 🏗️ Architecture & Features

```
                          ┌──────────────────────────────────────┐
                          │         Client Applications          │
                          └──────────────────┬───────────────────┘
                                             │ HTTP REST
                                             ▼
                          ┌──────────────────────────────────────┐
                          │   Spring Boot Web & Security Layer   │
                          │   (Role-Based Access Control)        │
                          └──────────────────┬───────────────────┘
                                             │
                                             ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                        Apache Camel 4 Middleware Pipeline                              │
│                                                                                        │
│  [direct:publish-to-kafka]                                                             │
│         │                                                                              │
│         ├─► Header Enrichment (Correlation ID, Event Type, Timestamp, Partition Key)    │
│         ├─► Payload Serialization (Automatic Jackson JSON Marshalling)                 │
│         ├─► Dynamic Topic Routing (toD: kafka:${header.kafka.TOPIC})                   │
│         ├─► Latency & Metric Interceptors (Micrometer & In-Memory Time Series)          │
│         └─► Fault Tolerance & Error Handling (DLQ Route: direct:kafka-dlq)              │
└────────────────────────────────────┬───────────────────────────────────────────────────┘
                                     │ Kafka Protocol
                                     ▼
                          ┌──────────────────────┐
                          │     Apache Kafka     │
                          │   (Event Streaming)  │
                          └──────────────────────┘
                                     ▲
                                     │ Query & Observe
┌────────────────────────────────────┴───────────────────────────────────────────────────┐
│                              Admin Metrics Portal (/admin)                             │
│                                                                                        │
│  • KPI Cards: Total Processed, Delivered %, Failed %, Avg/P95 Latency, Throughput      │
│  • Visualizations: Events by Type (Doughnut) & Messages per Topic (Bar)                │
│  • Interactive Test Console: Send mock events directly via Camel with real-time stats  │
│  • Live Event Stream Table: Real-time correlation ID, latency, status, payload size    │
│  • Security Gate: Strictly restricted to authenticated users with ROLE_ADMIN           │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 🔑 Security & Credentials

The portal is secured using **Spring Security** with role-based access control (RBAC):

| User | Password | Roles | Access Privileges |
| :--- | :--- | :--- | :--- |
| **`admin`** | `admin123` | `ROLE_ADMIN`, `ROLE_USER` | Full access to Admin UI (`/admin`), Admin Metrics API (`/api/v1/admin/**`), and Event Publishing API |
| **`user`** | `user123` | `ROLE_USER` | Access to Event Publishing API (`/api/v1/events/**`). Denied (403 Forbidden) on Admin UI and Admin Metrics |

These are development defaults. Override usernames, passwords and roles with
`APP_SECURITY_ADMIN_USERNAME`, `APP_SECURITY_ADMIN_PASSWORD`,
`APP_SECURITY_ADMIN_ROLES`, `APP_SECURITY_USER_USERNAME`,
`APP_SECURITY_USER_PASSWORD` and `APP_SECURITY_USER_ROLES`.

---

## ⚙️ Externalized Configuration

Runtime configuration lives in `src/main/resources/application.yml` and is
overridable with environment variables. `.env.example` lists every supported
variable with its default.

Key groups:

| Group | Variables | Examples |
| :--- | :--- | :--- |
| Server | `SERVER_PORT`, `SERVER_SHUTDOWN`, `SHUTDOWN_TIMEOUT` | `SERVER_PORT=8080` |
| Application | `APP_NAME`, `APP_VERSION`, `APP_ENV` | `APP_ENV=staging` |
| Kafka | `KAFKA_BROKERS`, `DEFAULT_TOPIC`, `KAFKA_RETRIES`, `KAFKA_ACKS`, `KAFKA_CLIENT_ID`, `KAFKA_COMPRESSION_TYPE`, `KAFKA_DLQ_ENDPOINT`, `KAFKA_ENABLE_IDEMPOTENCE`, `KAFKA_HEALTH_TIMEOUT_MS` | `KAFKA_BROKERS=broker:9092` |
| Publishing | `ALLOWED_TOPIC_PATTERN`, `MAX_BATCH_SIZE`, `KAFKA_MAX_REDELIVERIES`, `KAFKA_REDELIVERY_DELAY_MS`, `KAFKA_REDELIVERY_BACKOFF_MULTIPLIER` | `ALLOWED_TOPIC_PATTERN=events\\..*` |
| Security | `APP_SECURITY_*_USERNAME`, `_PASSWORD`, `_ROLES` | `APP_SECURITY_ADMIN_PASSWORD=change-me` |
| Request protection | `RATE_LIMIT_ENABLED`, `RATE_LIMIT_PER_MINUTE`, `MAX_REQUEST_BYTES`, `ALLOW_METRICS_RESET`, `TRUST_FORWARDED_FOR` | `RATE_LIMIT_PER_MINUTE=1200` |
| URLs / OpenAPI | `APP_BASE_URL`, `APP_OPENAPI_TITLE`, `APP_CONTACT_*`, `APP_LICENSE_*`, `SPRINGDOC_*` | `APP_BASE_URL=https://events.example.com` |
| Observability / UI | `OBSERVABILITY_CACHE_MS`, `UI_REFRESH_INTERVAL_MS` | `OBSERVABILITY_CACHE_MS=2000` |
| Sessions | `SESSION_COOKIE_SAME_SITE`, `SESSION_COOKIE_SECURE`, `SERVER_ERROR_INCLUDE_MESSAGE` | `SESSION_COOKIE_SAME_SITE=strict` |
| Management / logs | `MANAGEMENT_ENDPOINTS`, `LOG_LEVEL_ROOT`, `LOG_LEVEL_APP`, `LOG_LEVEL_CAMEL` | `LOG_LEVEL_APP=DEBUG` |

Load the example file in a shell:

```bash
set -a; source .env.example; set +a
./mvnw spring-boot:run
```

The Kafka topic is selected per request (`PublishRequest.topic`) or falls back
to `DEFAULT_TOPIC`. The broker list, DLQ endpoint, credentials, base URL,
Actuator exposure and Swagger paths no longer require code changes.

---

## 🛡️ Production hardening

- Per-instance request rate limiting and request-body size enforcement, with a
  bounded client-window map so unique-address floods cannot exhaust memory.
- Topic allowlist, bounded batch size, configurable redelivery/backoff and
  failure metadata headers before the DLQ route.
- Batch elements are validated individually; the DLQ route has its own error
  handler so a failing DLQ endpoint cannot loop through the global handler.
- Payload size is measured on the serialized bytes Kafka receives, including
  stream-based JSON marshalling.
- Kafka idempotent producer defaults (`enable.idempotence=true`, `acks=all`,
  bounded in-flight requests).
- Readiness combines Camel state, configuration and a real Kafka metadata check;
  the admin client receives only the producer's security-related settings.
- Swagger/OpenAPI and metric reset are disabled by the `prod` profile.
- Session cookies are HTTP-only with `SameSite=Lax`; production adds
  `Secure`, trusts ingress `X-Forwarded-*` headers and never exposes exception
  messages or stack traces.
- Chart.js is bundled locally. The CSP uses a per-request nonce for scripts, so
  `script-src 'unsafe-inline'` is not required; inline event handlers were
  replaced with `addEventListener` bindings.
- Unexpected failures return a sanitized RFC 7807 500 with a correlation id,
  while Spring framework exceptions keep their original status.
- `application-prod.yml` requires explicit credentials and Kafka SASL settings;
  there are no production defaults for secrets.
- The dashboard polls less frequently and snapshot aggregation is cached.

## 🚀 Deployment

- `Dockerfile` — multi-stage, non-root runtime image with a container
  `HEALTHCHECK` and OCI labels.
- `compose.yaml` — local Kafka (KRaft), topic bootstrap, app and Prometheus,
  with separate internal/external Kafka listeners and a broker health check.
- `scripts/smoke-test.sh` — readiness, publish/consume and Prometheus scrape
  verification, also run by the CI smoke job.
- `deploy/kubernetes/` — Namespace, ConfigMap, Deployment, Service, Ingress,
  HPA, PDB, NetworkPolicy and ServiceAccount with Kustomize.
- `deploy/README.md` — image build, Kubernetes secret requirements and Kafka
  production guidance.

See `deploy/README.md` for the cloud deployment steps.

---

## 📡 API Reference

### 1. Publish Event via Middleware
`POST /api/v1/events/publish`

**Request Headers:** `Content-Type: application/json`, `Authorization: Basic YWRtaW46YWRtaW4xMjM=`

**Request Body:**
```json
{
  "eventType": "ORDER_CREATED",
  "topic": "events.orders",
  "key": "ORD-10023",
  "source": "checkout-service",
  "payload": {
    "orderId": "ORD-10023",
    "customerId": "CUST-491",
    "amount": 149.99,
    "currency": "USD"
  },
  "metadata": {
    "region": "us-east-1",
    "version": "1.0"
  }
}
```

**Response (200 OK):**
```json
{
  "correlationId": "48b6c0e8-090d-45db-9a8d-2947b5ea4420",
  "status": "SUCCESS",
  "message": "Event published successfully to Kafka via Camel middleware",
  "topic": "events.orders",
  "eventType": "ORDER_CREATED",
  "timestamp": 1795829100000,
  "durationMs": 4
}
```

---

### 2. Admin Metrics API (Admin Only)
`GET /api/v1/admin/metrics`

Returns aggregated processing statistics, latency percentiles (average, min, max, P95), throughput, event type breakdown, and recent processed messages.

---

### 3. Reset Admin Metrics (Admin Only)
`POST /api/v1/admin/metrics/reset`

Resets the message counters, latency distributions, and recent message history.

---

### 4. Admin Observability API (Admin Only)
`GET /api/v1/admin/observability`

Returns a consolidated runtime snapshot: JVM uptime, heap/non-heap memory, thread and GC counts, HTTP request counts and latency, message-pipeline counters, Camel context status and route count, Kafka broker configuration, and component health entries.

---

### 5. Public Health Projection
`GET /api/v1/observability/health`

Returns a minimal unauthenticated projection with `status`, `application`, `version`, `uptimeSeconds` and `timestamp`. It is intended for load balancers and Kubernetes probes. The detailed Actuator health endpoint remains available at `/actuator/health`.

---

## 📘 Swagger / OpenAPI

Interactive API documentation is published with springdoc-openapi:

- **Swagger UI**: `http://localhost:8080/swagger-ui.html`
- **OpenAPI 3 JSON**: `http://localhost:8080/v3/api-docs`
- **OpenAPI 3 YAML**: `http://localhost:8080/v3/api-docs.yaml`

Use the **Authorize** button with `admin/admin123` or `user/user123`. Every controller endpoint is tagged and documented, including request/response schemas, validation errors, security requirements and the optional `X-Correlation-ID` header.

---

## 📬 Postman Collection

Ready-to-run requests are in `postman/`:

- `postman/camel-kafka-publisher.postman_collection.json`
- `postman/camel-kafka-publisher.postman_environment.json`

Import both into Postman, select the **Camel Kafka Publisher - Local** environment and run the collection. The collection covers:

1. Health, Actuator, Prometheus, OpenAPI and Swagger UI checks.
2. Single order, payment and default-topic publishes.
3. Batch publishing.
4. Validation (`400`) and authentication (`401`) examples.
5. Admin metrics, observability snapshot, reset, dashboard HTML and authorization (`403`) examples.

Set `baseUrl` to `http://localhost:8080`. Publishing requires a Kafka broker; by default the collection targets the configured Kafka broker.

---

## 📈 Observability

- **Structured JSON logs** (`logback-spring.xml`): every console line is a JSON object with `application`, `version`, `environment`, `correlationId`, logger, thread, level and timestamp. Run with `--spring.profiles.active=plain` for human-readable logs.
- **Correlation IDs**: incoming `X-Correlation-ID` headers are validated and reused; otherwise a UUID is generated, echoed on the response and propagated to Camel using MDC logging.
- **Metrics**: Micrometer counters/timers for Kafka publishing plus Prometheus scraping at `/actuator/prometheus` (public read-only scrape endpoint).
- **Health**: Actuator health indicator `camelKafka` reports Camel and Kafka configuration state.
- **Dashboard**: the admin UI includes live cards for JVM uptime, heap, threads, GC, HTTP traffic, message pipeline health, Camel state, Kafka brokers, and a component health table.

---

## 🖥️ Admin User Interface

The admin user interface is located at **`http://localhost:8080/admin`** (or `/admin/dashboard`).

Key UI features:
1. **Live KPI Dashboard**: Total messages processed, success and failure rates, active throughput (msg/s), and average/min/max/P95 latencies.
2. **Chart.js Visualizations**: Real-time distribution by event type and topic.
3. **Interactive Test Publisher Console**: Compose and dispatch sample events (with pre-built templates for Orders, Payments, User Registrations, and IoT telemetry) directly through Camel into Kafka, watching KPIs update in real time.
4. **Live Stream Table**: Inspect correlation IDs, execution durations, payload sizes, and delivery statuses. Includes instant text filtering and configurable auto-refresh.

---

## 🧪 Test Suite

The test suite consists of **116 tests** across unit, integration, UI and functional layers, with JaCoCo gates of **80% line and branch coverage per class** and **80% line and branch coverage for the bundle**. Current coverage is approximately 99.7% of lines and 91.5% of branches. The Testcontainers suite is skipped when Docker is unavailable and runs in CI.

- **Unit Tests**:
  - `MessageMetricsServiceTest` / `MessageMetricsServiceEdgeCasesTest`: Counters, percentile calculations, distributions, rolling windows, history caps, Micrometer gauges and reset operations.
  - `EventPublishingControllerTest`, `AdminMetricsRestControllerTest`, `AdminDashboardControllerTest`, `ObservabilityRestControllerTest`: REST and view contracts, validation, status codes and batch publishing.
  - `EventPublisherServiceTest`: Header enrichment, default topic selection, metadata propagation, success/failure translation and batch behavior.
  - `KafkaProducerRouteCamelTest`: Camel route header enrichment, JSON serialization, success metrics, default-topic fallback and DLQ failure handling using `AdviceWith` and mock endpoints.
  - `KafkaCamelConfigTest`, `KafkaHealthConfigTest`, `SecurityConfigTest`, `ConfigurationPropertiesTest`, `ModelCoverageTest`: Configuration holders, credentials, hardening limits, admin-client security filtering and complete DTO accessor coverage.
  - `ObservabilityMetricsTest`, `ObservabilityServiceTest`, `CorrelationIdFilterTest`, `RequestProtectionFilterTest`, `CspNonceFilterTest`, `CspNonceModelAdviceTest`, `CamelKafkaHealthIndicatorTest`, `KafkaConnectivityHealthIndicatorTest`: HTTP telemetry, snapshot caching, correlation/MDC, rate limiting, tracked-client bounds, CSP nonces, readiness and Actuator health states.
  - `GlobalExceptionHandlerTest`: RFC 7807 validation, malformed-body, type-mismatch, 405, 415, 404, sanitized 500 and response-status handling.
- **Integration Tests**:
  - `AdminSecurityIntegrationTest`: Validates Spring Security rules (unauthenticated redirect, standard user 403 Forbidden, admin user 200 OK) including the observability endpoints.
  - `KafkaPublishingIntegrationTest`: Spins up an embedded Kafka broker, routes messages through Camel, and verifies consumption with a real Kafka client consumer.
  - `KafkaTestcontainersIntegrationTest`: Publishes and consumes through a real Kafka container; skipped automatically when Docker is unavailable.
- **UI Tests**:
  - `AdminUiIntegrationTest`: Renders the dashboard through the full security/MVC stack and asserts the exact HTML contract — nonce-based CSP matching the inline script, local Chart.js, absence of inline event handlers, KPI/chart/publisher controls, template shortcuts and configured refresh interval.
  - `AdminUiMetricsResetDisabledTest`: Verifies that disabling metric resets hides the reset control while keeping refresh and publishing available.
  - `LoginUiIntegrationTest`: Secure login form rendering with CSRF, successful form login, invalid credentials, admin-role protection and logout redirect.
- **Functional / End-to-End Tests**:
  - `EndToEndEventProcessingFunctionalTest`: Full end-to-end scenario exercising authentication, multi-event publishing through Camel into Kafka, metrics aggregation, observability endpoints and admin UI rendering.

To run the entire test suite and verification pipeline:
```bash
./mvnw verify
```

To run the application:
```bash
./mvnw spring-boot:run
```

The Maven Wrapper pins Maven 3.9.9, so the build does not depend on a local
Maven installation. The `Makefile` exposes the same workflows:

```bash
make verify   # tests, coverage, static analysis, Javadoc
make up       # Kafka, app and Prometheus via Docker Compose
make smoke    # readiness, publish/consume and Prometheus checks
make down
```

> On some Docker Desktop installations Testcontainers cannot auto-detect the
> daemon socket, so that one test skips locally. The container build and the
> compose smoke test still exercise the same publish/consume path.

---

## ✅ Verification Pipeline

`mvn verify` (or `./mvnw verify`) runs, in order:

1. **Maven Enforcer** – requires Java 21+ and Maven 3.9+.
2. **Surefire** – unit, integration and functional tests, with one automatic retry for flaky infrastructure tests.
3. **JaCoCo** – coverage report and quality gate (`target/site/jacoco`), requiring 80% line and branch coverage per class and for the bundle.
4. **Checkstyle** – naming, imports, whitespace, Javadoc presence and style rules (`config/checkstyle/checkstyle.xml`).
5. **PMD** – unused imports/locals/fields, `System.out` usage and empty control statements (`config/pmd/pmd-ruleset.xml`).
6. **SpotBugs** – bytecode bug patterns with a curated exclusion filter (`config/spotbugs/spotbugs-exclude.xml`).
7. **Javadoc** – API documentation generation with `doclint`.
8. **Testcontainers** – real Kafka publisher/consumer verification on Docker-capable runners.
9. **CodeQL, dependency review, Trivy and CycloneDX** – security and supply-chain checks in GitHub Actions.
10. **Container build** – multi-stage image build and critical/high vulnerability gate.
11. **Compose smoke test** – starts the full stack, runs `scripts/smoke-test.sh`, and stops it again in CI.

The same pipeline runs in GitHub Actions (`.github/workflows/ci.yml`) on every push and pull request, and uploads test, coverage, static-analysis, SBOM and Javadoc reports as build artifacts.
