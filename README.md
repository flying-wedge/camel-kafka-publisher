# Apache Camel ↔ Kafka Middleware Spring Boot Application

A production-ready Spring Boot 4 & Apache Camel 4 middleware service designed for routing and publishing events to Apache Kafka with enterprise telemetry, comprehensive security, and an interactive Admin Metrics Dashboard.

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
│         ├─► Fixed Kafka Endpoint + Validated OVERRIDE_TOPIC Header                      │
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
│  • Live Event Stream Table: Real-time correlation ID, latency, status, topic and key        │
│  • Security Gate: Strictly restricted to authenticated users with ROLE_ADMIN           │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 🔑 Security & Credentials

The application has two security boundaries:

- **Machine API** (`/api/**`): stateless HTTP Basic by default, or OIDC bearer
  tokens when `OIDC_ENABLED=true`. CSRF is disabled because no cookies are used.
- **Browser UI** (`/admin/**` and `/admin/api/**`): form login with a session
  cookie and CSRF protection. The dashboard sends the CSRF token from meta tags;
  credentials are never embedded in JavaScript.

| Profile | User | Password | Roles | Access |
| :--- | :--- | :--- | :--- | :--- |
| `local` only | **`admin`** | `admin123` | `ROLE_ADMIN`, `ROLE_USER` | Dashboard, admin API and event API |
| `local` only | **`user`** | `user123` | `ROLE_USER` | Event API |
| any other | required | required | configurable | Startup fails for blank, default or <12-character passwords |

The default credentials exist **only** in `application-local.yml`. Activate that
profile explicitly for local runs (`-Dspring-boot.run.profiles=local` or
`SPRING_PROFILES_ACTIVE=local`); a bare run fails closed instead of silently
using `admin/admin123`. The login page renders the credential hint only in the
local profile. In every other profile supply `APP_SECURITY_ADMIN_USERNAME`,
`APP_SECURITY_ADMIN_PASSWORD`, `APP_SECURITY_USER_USERNAME` and
`APP_SECURITY_USER_PASSWORD` from a secret manager.

Report suspected vulnerabilities privately through this repository's GitHub
Security Advisories (**Security** tab → **Report a vulnerability**); never open
a public issue containing exploit details. The full policy is in `SECURITY.md`.

---

## ⚙️ Externalized Configuration

Runtime configuration lives in `src/main/resources/application.yml` and is
overridable with environment variables. `.env.example` lists every supported
variable with its default.

Key groups:

| Group | Variables | Examples |
| :--- | :--- | :--- |
| Server | `SERVER_PORT`, `SERVER_SHUTDOWN`, `SHUTDOWN_TIMEOUT`, `MANAGEMENT_PORT` | `SERVER_PORT=8080`, `MANAGEMENT_PORT=8081` |
| Application | `APP_NAME`, `APP_VERSION`, `APP_ENV` | `APP_ENV=staging` |
| Kafka | `KAFKA_BROKERS`, `DEFAULT_TOPIC`, `KAFKA_RETRIES`, `KAFKA_ACKS`, `KAFKA_CLIENT_ID`, `KAFKA_COMPRESSION_TYPE`, `KAFKA_DLQ_ENDPOINT`, `KAFKA_ENABLE_IDEMPOTENCE`, `KAFKA_HEALTH_TIMEOUT_MS` | `KAFKA_BROKERS=broker:9092` |
| Log-only consumer | `KAFKA_CONSUMER_ENABLED`, `KAFKA_CONSUMER_TOPIC`, `KAFKA_CONSUMER_GROUP`, `KAFKA_CONSUMER_AUTO_OFFSET_RESET` | `KAFKA_CONSUMER_ENABLED=true` |
| DLQ retention / exposure | `DLQ_RETENTION_DAYS`, `DLQ_PAYLOAD_EXPOSURE`, `DLQ_MAX_PAYLOAD_CHARS` | `DLQ_PAYLOAD_EXPOSURE=redact` |
| Publishing | `ALLOWED_TOPIC_PATTERN`, `MAX_BATCH_SIZE`, `KAFKA_MAX_REDELIVERIES`, `KAFKA_REDELIVERY_DELAY_MS`, `KAFKA_REDELIVERY_BACKOFF_MULTIPLIER` | `ALLOWED_TOPIC_PATTERN=events\\..*` |
| Security | `APP_SECURITY_*_USERNAME`, `_PASSWORD`, `_ROLES` | `APP_SECURITY_ADMIN_PASSWORD=change-me` |
| Request protection | `RATE_LIMIT_ENABLED`, `RATE_LIMIT_PER_MINUTE`, `MAX_REQUEST_BYTES`, `ALLOW_METRICS_RESET`, `TRUSTED_PROXY_RANGES`, `LOGIN_MAX_ATTEMPTS`, `LOGIN_LOCKOUT_MS` | `TRUSTED_PROXY_RANGES=10.42.0.0/16` |
| OIDC (optional) | `OIDC_ENABLED`, `OIDC_ISSUER_URI`, `OIDC_JWK_SET_URI`, `OIDC_AUDIENCES`, `OIDC_AUTHORITIES_CLAIM`, `OIDC_AUTHORITY_PREFIX` | `OIDC_ENABLED=true`, `OIDC_AUDIENCES=camel-api` |
| URLs / OpenAPI | `APP_BASE_URL`, `APP_OPENAPI_TITLE`, `APP_CONTACT_*`, `APP_LICENSE_*`, `SPRINGDOC_*` | `APP_BASE_URL=https://events.your-company.com` |
| Observability / UI | `OBSERVABILITY_CACHE_MS`, `UI_REFRESH_INTERVAL_MS` | `OBSERVABILITY_CACHE_MS=2000` |
| Sessions | `SESSION_COOKIE_SAME_SITE`, `SESSION_COOKIE_SECURE`, `SERVER_ERROR_INCLUDE_MESSAGE` | `SESSION_COOKIE_SAME_SITE=strict` |
| Management / logs / tracing | `MANAGEMENT_ENDPOINTS`, `LOG_LEVEL_*`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SAMPLING_PROBABILITY` | `SPRING_PROFILES_ACTIVE=prod,tracing` |

Load the example file in a shell:

```bash
set -a; source .env.example; set +a
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

The Kafka topic is selected per request (`PublishRequest.topic`) or falls back
to `DEFAULT_TOPIC`. Topics must match the configured allowlist (strict
Kafka-safe characters by default) and are passed to Camel through the
`KafkaConstants.OVERRIDE_TOPIC` header, never interpolated into an endpoint URI.

An optional **log-only consumer** reads a separate topic (`events.consumer` by
default) and logs each message at INFO without processing, publishing or
recording metrics. Enable it with `KAFKA_CONSUMER_ENABLED=true` and set
`KAFKA_CONSUMER_TOPIC` / `KAFKA_CONSUMER_GROUP` as needed. It is disabled by
default so no consumer group is created in existing deployments or tests.

---

## 🛡️ Production hardening

- **Management isolation (S2):** Actuator and Prometheus listen on port `8081`,
  excluded from the public ingress, restricted by NetworkPolicy and exposed with
  `show-details: never` outside local development. Health probes use the
  management port.
- **Credential safety (S3):** default credentials live only in
  `application-local.yml`. Bean validation plus a startup guard reject blank,
  well-known and short production passwords. The login hint is local-only.
- **Spoof-resistant rate limiting (S4):** client identity is the rightmost
  untrusted hop of `X-Forwarded-For`; proxies must be listed in
  `TRUSTED_PROXY_RANGES`. The per-client window cache is bounded and evicts a
  batch instead of clearing every counter.
- **Body limits (S5):** every request body is wrapped in a counting stream, so
  `Content-Length` forgery and `Transfer-Encoding: chunked` cannot bypass the
  limit; overflow returns 413.
- **CSRF (S6):** machine endpoints are stateless Basic/OIDC with no cookies and
  no CSRF; dashboard state changes use session cookies plus a CSRF token on
  `/admin/api/**`. The dashboard never embeds credentials.
- **Login protection (S7):** per-username and per-address failure windows,
  lockout with `Retry-After`, dedicated audit events, and an optional OIDC
  resource-server profile.
- **No internal detail leakage (S8):** publish responses carry stable error
  codes and generic messages; causes are logged with the correlation ID.
- **Input validation (S9):** bounded/patterned event type, topic, key, source,
  metadata and idempotency key. Metadata is `Map<String,String>` with entry and
  value limits. Null batch elements return 400.
- **Bounded cardinality (S10):** HTTP metric labels use the handler pattern or
  a fixed bucket; event/topic distributions are capped at 50 keys plus
  `__other__`; recent history is capped.
- **Topic safety (S11):** strict allowlist by default and a fixed Kafka endpoint
  using `OVERRIDE_TOPIC`, eliminating endpoint-option injection and unbounded
  dynamic endpoints.
- **Browser hardening (S12):** Swagger/OpenAPI are disabled outside local/dev;
  CSP has no `style-src 'unsafe-inline'`; styles are external files; the
  dashboard renders data with `textContent`/DOM APIs (no `innerHTML`), and
  sensitive partition keys are not logged at INFO.
- **Circuit breaker and bulkhead (A1):** consecutive delivery failures open a
  circuit; a bounded semaphore caps concurrent publishes; batches have a
  45-second wall-clock budget; Kafka delivery timeout is 30 seconds, below the
  55-second ingress timeout.
- **DLQ durability (A2):** the DLQ route retries the configured endpoint and
  persists failures to an hourly append-only fallback file. Admin endpoints list
  and replay entries; Prometheus alerts fire on fallback use and data loss.
- **Idempotency (A3):** optional `idempotencyKey` with a pluggable store
  (in-memory, bounded, TTL) suppresses duplicate client retries. Delivery is
  at-least-once; exactly-once is not claimed.
- **Health (A4):** readiness checks every Camel route's status, caches Kafka
  connectivity for a short TTL, and an optional startup preflight verifies
  topic/ACL access with the same typed client settings as the producer.
- **Graceful shutdown (A5):** Spring drains for 35 seconds, Kafka delivery
  times out at 30 seconds, Kubernetes allows 60 seconds with a 10-second
  preStop delay.
- **Governance:** Apache-2.0 LICENSE/NOTICE, SECURITY.md, CODEOWNERS and CI
  gates for tests, coverage, static analysis, dependency hygiene, RAT, Semgrep,
  IaC/container/shell lint, SBOM and vulnerability scans.

### Residual risk (accepted, documented)

| Risk | Mitigation / decision |
| :--- | :--- |
| In-memory idempotency store is per replica | Pluggable `IdempotencyStore`; use a shared Redis/DB implementation for multi-replica duplicate suppression. At-least-once semantics remain. |
| DLQ fallback is a local file store | Kubernetes uses an `emptyDir`; replace with a PVC or object-store-backed implementation for cross-pod durability. Alerting covers lost entries. |
| Rate limiter and login lockout are per instance | Enforce global limits at the ingress/API gateway and use shared lockout storage for multi-replica deployments. |
| Dashboard HTTP sessions are in-memory per replica | nginx cookie affinity keeps a browser on one replica, but sessions are not shared; use Spring Session backed by Redis/DB for failover and pod-loss tolerance. |
| OIDC is optional, disabled by default and protects the machine API only | Enable it with `OIDC_ENABLED=true`, issuer/JWK settings and `OIDC_AUDIENCES` when an IdP is available; Basic remains for machine clients. Protect the browser dashboard with ingress SSO/VPN or add an OAuth2 client login flow if browser SSO is required. |
| No Schema Registry/Avro/Protobuf | JSON envelopes only. Add a schema registry profile and serializer before enforcing schemas. |
| Management port is unauthenticated | Separated from the ingress, restricted by NetworkPolicy and `show-details: never`. Add Basic/mTLS at the monitoring layer if required. |
| OTLP exporter is best-effort | Tracing is sampled and disabled by default; export failures never block publishing. |

## 🚀 Deployment

- `Dockerfile` — multi-stage, digest-pinned builder and runtime bases, non-root
  UID/GID 999, wildcard JAR copy, reproducible build timestamp, readiness
  healthcheck on port 8081 and `MaxRAMPercentage=65`. Refresh the pinned runtime
  digest (and rebuild) when upstream publishes base-image security updates.
- `compose.yaml` — local Kafka (KRaft), topic bootstrap, app, and Prometheus
  with digest-pinned images. Management is published only on `127.0.0.1:8081`.
- `scripts/smoke-test.sh` — readiness on the management port, publish/consume
  and Prometheus scrape verification; run by `make smoke` and CI.
- `deploy/kubernetes/` — Namespace with restricted Pod Security labels,
  ConfigMap, Deployment (UID 999, read-only root filesystem, probes on the
  management port, 60-second grace period, kustomize-generated ConfigMap
  name suffix), Service (separate management port), Ingress as an envsubst
  template for `${INGRESS_HOST}` with no actuator paths, 55-second proxy
  timeouts and nginx cookie affinity for dashboard sessions, HPA (CPU plus a
  documented custom-metric option), PDB, NetworkPolicy (Kafka
  9092/9093/9094, OTLP, kubelet probes), ServiceMonitor (the optional PodMonitor
  is excluded to avoid duplicate scrapes), PriorityClass and ServiceAccount.
- `deploy/README.md` — image build, templated ingress render/apply flow,
  Kubernetes secret requirements, digest pinning, External/Sealed Secrets
  rotation and Kafka production guidance.

Set `INGRESS_HOST` to the real public hostname and render the ingress before
applying; `deploy/README.md` documents the safe `kubectl apply -k` flow. Sticky
cookies improve dashboard routing across replicas but do not replace shared
session storage.

```bash
export INGRESS_HOST="events.your-company.com"   # replace with your public DNS name
kubectl kustomize deploy/kubernetes \
  | envsubst '${INGRESS_HOST}' \
  | kubectl apply -f -
```

See `deploy/README.md` for the cloud deployment steps.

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

### 2. Publish a Batch
`POST /api/v1/events/publish/batch`

Accepts a JSON array of publish requests (same schema as the single-event
endpoint) and returns one result per request. The array is capped by
`MAX_BATCH_SIZE`; exceeding it returns `413`.

---

### 3. Admin Metrics API (Admin Only)
`GET /api/v1/admin/metrics`

Returns aggregated processing statistics, latency percentiles (average, min, max, P95), throughput, event type breakdown, and recent processed messages.

---

### 4. Reset Admin Metrics (Admin Only)
`POST /api/v1/admin/metrics/reset`

Resets the message counters, latency distributions, and recent message history.

---

### 5. Dead-Letter Fallback (Admin Only)
`GET /api/v1/admin/dlq?limit=100` lists retained fallback entries.
`POST /api/v1/admin/dlq/replay?limit=100` replays them through the publishing
route, preserving the original topic and partition key. Payloads exposed by the
list endpoint are truncated or redacted according to
`DLQ_PAYLOAD_EXPOSURE`; replay always uses the original stored payload.

---

### 6. Admin Observability API (Admin Only)
`GET /api/v1/admin/observability`

Returns a consolidated runtime snapshot: JVM uptime, heap/non-heap memory, thread and GC counts, HTTP request counts and latency, message-pipeline counters, Camel context status and route count, Kafka broker configuration, and component health entries.

---

### 7. Public Health Projection
`GET /api/v1/observability/health`

Returns a minimal unauthenticated projection with `status`, `application`, `version`, `uptimeSeconds` and `timestamp`. It is intended for load balancers and Kubernetes probes. The detailed Actuator health endpoint remains available at `/actuator/health`.

---

## 📘 Swagger / OpenAPI

Interactive API documentation is published with springdoc-openapi:

OpenAPI is **disabled by default** and enabled only by the `local`/`dev`
profiles (`SPRINGDOC_ENABLED=true`). Local URLs:

- **Swagger UI**: `http://localhost:8080/swagger-ui.html`
- **OpenAPI 3 JSON**: `http://localhost:8080/v3/api-docs`
- **OpenAPI 3 YAML**: `http://localhost:8080/v3/api-docs.yaml`

Use the **Authorize** button with the local-only credentials. Never enable
Swagger in production. Every public API operation is tagged and documented,
including request/response schemas, validation errors, security requirements and
the optional `X-Correlation-ID` header. Browser-session, landing and crawler
endpoints are intentionally hidden from the API document; an OpenAPI contract
test enforces both the public surface and the exclusions.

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
5. Admin metrics, observability snapshot, reset and authorization (`403`) examples.

Set `baseUrl` to `http://localhost:8080`. Publishing requires a Kafka broker; by default the collection targets the configured Kafka broker.

---

## 📈 Observability

- **Structured JSON logs** (`logback-spring.xml`): every console line is a JSON object with `application`, `version`, `environment`, `correlationId`, logger, thread, level and timestamp. Run with `--spring.profiles.active=local,plain` for human-readable logs.
- **Correlation IDs**: incoming `X-Correlation-ID` headers are validated and reused; otherwise a UUID is generated, echoed on the response and propagated to Camel using MDC logging.
- **Metrics**: Micrometer counters/timers for Kafka publishing and a dedicated
  HTTP metric with bounded URI labels. Prometheus scrapes
  `http://<pod>:8081/actuator/prometheus` on the management port.
- **Health**: `camelKafka` checks every route's status; `kafkaConnectivity`
  caches `describeCluster` for 10 seconds. Readiness also includes an optional
  startup topic/ACL preflight.
- **Alerting**: `deploy/prometheus/alerts.yml` defines availability, failure-rate,
  latency, DLQ fallback/loss, 5xx and login-failure alerts;
  `deploy/grafana/dashboard.json` is a ready SLO dashboard.
- **Tracing**: `SPRING_PROFILES_ACTIVE=prod,tracing` enables OTLP export
  (`OTEL_EXPORTER_OTLP_ENDPOINT`, sampled at 10% by default).
- **Dashboard**: the admin UI includes live cards for JVM uptime, heap, threads, GC, HTTP traffic, message pipeline health, Camel state, Kafka brokers, and a component health table.

### Operations runbook

| Symptom | What to check | Action |
| --- | --- | --- |
| Publishes return `503` / `circuit_open` | `CamelKafkaPublishingCircuitOpen`, broker reachability, delivery timeouts | Restore Kafka connectivity; the circuit re-admits one probe after `PUBLISH_CIRCUIT_OPEN_MS`. |
| Readiness is `DOWN` | `/actuator/health/readiness`, `kafkaConnectivity`, startup preflight logs | Fix broker/topic/ACL access; liveness stays separate from Kafka readiness. |
| Events appear in the DLQ | `CamelKafkaDlqFallback`/`CamelKafkaDlqLost`, `/api/v1/admin/dlq` | Inspect with `GET /api/v1/admin/dlq`, then replay with `POST /api/v1/admin/dlq/replay`. |
| Replay does not drain | Replay budget/serialization logs, permanently failing topic, Kafka permissions | Fix the target topic or permissions; replay is serialized and oldest-file-first. |
| Login lockouts affect a client | `/login?locked=true`, audit logs, login-failure metrics | Wait for `LOGIN_LOCKOUT_MS` or reset the client address; counters are per instance. |
| Management scrape fails | NetworkPolicy, `MANAGEMENT_PORT`, dedicated port validation | Allow the monitoring namespace to reach `8081`; never expose it through the public ingress. |
| OIDC tokens rejected | `OIDC_AUDIENCES`, issuer, JWK set URI, `roles`/`scope` claim mapping | Configure the exact audience, issuer and authority prefix; startup fails if they are missing. |

**Scaling limits:** idempotency, rate limiting, login lockout and dashboard HTTP
sessions are in-memory and per replica. nginx cookie affinity keeps a browser on
one replica, but it does not share sessions. Use Spring Session backed by
Redis/DB and shared idempotency/lockout stores before scaling horizontally. The
DLQ fallback is a local file; use a PVC or an external durable store if entries
must survive pod rescheduling.

**Configuration checklist:** activate `prod` explicitly, supply strong secrets, set `MANAGEMENT_PORT` to a distinct port, set `TRUSTED_PROXY_RANGES`/`TRUSTED_PROXY_REGEX` to the exact ingress/node CIDRs, terminate TLS at the edge, and configure OIDC audiences if OIDC is enabled.

---

## 🖥️ Admin User Interface

The admin user interface is located at **`http://localhost:8080/admin`** (or `/admin/dashboard`).

Key UI features:
1. **Live KPI Dashboard**: Total messages processed, success and failure rates, active throughput (msg/s), and average/min/max/P95 latencies.
2. **Chart.js Visualizations**: Real-time distribution by event type and topic.
3. **Interactive Test Publisher Console**: Compose and dispatch sample events (with pre-built templates for Orders, Payments, User Registrations, and Inventory alerts) directly through Camel into Kafka, watching KPIs update in real time.
4. **Live Stream Table**: Inspect correlation IDs, execution durations, keys, topics and delivery statuses. Includes configurable auto-refresh.
5. **Responsive layout**: The dashboard, login page and public landing page adapt to phones, tablets and desktop screens. Tables scroll horizontally on narrow screens, touch targets meet mobile sizing guidance, and reduced-motion preferences are respected.
6. **SEO and AI discovery**: The public landing page ships canonical, Open Graph, Twitter and JSON-LD metadata. `/robots.txt`, `/sitemap.xml` and `/llms.txt` describe the public surface, while admin pages send `noindex` metadata and an `X-Robots-Tag` header. A web app manifest and SVG favicon provide mobile browser metadata.

---

## 🧪 Test Suite

The suite contains **340+ tests** across unit, integration, browser-opt-in and
functional layers. JaCoCo enforces **80% line and branch coverage per class**
and for the bundle. Docker is required by default for the real-broker
Testcontainers test; CI cannot silently skip it, and developers can opt out
explicitly with `-DskipDockerTests=true`.

Security and reliability tests include:

- strict correlation-ID validation and DOM-only dashboard rendering;
- spoofed `X-Forwarded-For`, chunked body overflow and CSRF rejection;
- null batch elements, metadata/key limits and endpoint-option injection;
- login lockout, startup credential validation and management-port isolation;
- circuit breaker, bulkhead, idempotency, DLQ fallback and replay;
- bounded Micrometer/event/topic cardinality;
- a desktop Playwright suite (tag `browser`, excluded from the default build)
  covering the landing page, login/logout, chart rendering, CSRF publisher
  requests, XSS-safe rendering, CSP and axe accessibility checks without
  unexpected console or JavaScript errors;
- a mobile Playwright suite at 390×844 and 320×568 phone viewports covering
  responsive grids, horizontal-overflow checks, 40 px touch targets, table
  scrolling, publisher validation and the CSRF/logout journey;
- the browser engine is selectable with `-Dbrowser=chromium|firefox|webkit`
  (Chromium by default); `make browser-engine BROWSER=...` runs one engine and
  `make browser-all` runs all three.

```bash
./mvnw clean verify                 # full local gate
./mvnw -DskipDockerTests=true verify  # no Docker locally
make up && make smoke && make down   # Compose end-to-end
make up && make chaos && make down   # broker-outage fail-fast/recovery check
make up && make load && make down    # optional k6 steady publish load/soak probe
JAVA_HOME=/path/to/jdk21 make verify-java21  # or jdk27; JAVA_HOME is required
```

The Maven Wrapper pins Maven 3.9.9 and its SHA-256 checksum.

---

## ✅ Verification Pipeline

`./mvnw verify` runs:

1. **Maven Enforcer** – Java 21+ and Maven 3.9+, duplicate dependency ban.
2. **Surefire** – all tests, no automatic retries, browser tag excluded.
3. **JaCoCo** – coverage report and 80% line/branch gate per class and bundle.
4. **Checkstyle** – production and test sources, Javadoc presence/style,
   naming, imports, whitespace and bug-prone constructs.
5. **PMD** – type-resolved rules for correctness, unused code, error-prone and
   multithreading issues, including test sources.
6. **SpotBugs** – bytecode analysis with narrow, class-specific exclusions.
7. **Dependency analysis** – fails on used-but-undeclared dependencies.
8. **Javadoc** – `doclint` with warnings treated as errors.
9. **RAT** – Apache-2.0 license-header gate for Java sources.
10. **CycloneDX SBOM** – generated at `package` for every build.
11. **Reproducible build timestamp** – `project.build.outputTimestamp`.

CI adds, in separate pinned jobs:

- OSV-Scanner over the CycloneDX SBOM (`target/bom.json`) and OWASP
  Dependency-Check from a single `package` build; when the NVD secret is not
  configured, a Trivy SBOM scan over the same SBOM runs instead so the gate is
  never silently skipped;
- CodeQL, dependency review, Trivy container scan and image SBOM;
- Semgrep (local rules and the OWASP/security-audit registry), kubeconform
  with Prometheus Operator CRD schemas, kube-linter, hadolint, shellcheck,
  actionlint and Compose validation;
- gitleaks secret scanning of the working tree and history;
- a Playwright matrix: Chromium desktop/mobile plus a real-broker publish test,
  WebKit desktop/mobile, and Firefox desktop;
- an OWASP ZAP baseline DAST scan against the running Compose stack, with
  reports uploaded as build artifacts;
- the Compose smoke test — a stopped Kafka broker or an unreachable Prometheus
  is a hard failure, never a skip — always followed by `docker compose down -v`;
- an opt-in broker-outage chaos job (`workflow_dispatch` only) that runs
  `make chaos` against the Compose stack and verifies fail-fast publishing plus
  recovery without destabilizing normal PRs;
- a nightly/manual PIT mutation-testing job for the security/config packages,
  also available locally as
  `./mvnw -Pmutation-testing test-compile org.pitest:pitest-maven:mutationCoverage`
  or `make mutation`.

### Security gate thresholds

| Gate | Threshold | Exception policy |
| --- | --- | --- |
| OSV-Scanner | any matched vulnerability | `.github/osv-scanner.toml`; advisory link, justification and expiry required |
| OWASP Dependency-Check | CVSS >= 7.0 | `config/dependency-check-suppressions.xml`; advisory link and expiry required |
| Trivy (image) | CRITICAL/HIGH with a fix available | `--ignore-unfixed`; `.trivyignore` with justification if ever needed |
| Dependency review | HIGH and above | pull requests only |
| Semgrep | custom ERROR+WARNING and registry ERROR rules | narrow `paths` filters in `.semgrep.yml` |

OSV exceptions are deliberately empty: currently reported lz4-java and
snappy-java advisories have fixed versions and must be remediated by upgrading
the dependencies rather than suppressed. `NVD_API_KEY` may be set as a repository
secret to enable the OWASP Dependency-Check gate; when it is absent the gate is
skipped with a warning and OSV-Scanner plus Trivy remain active. No secret is
required for the pipeline to run.
Downloaded binaries (OSV-Scanner, hadolint, kubeconform, kube-linter, gitleaks
and actionlint) are pinned to a verified SHA-256 digest and fetched with
`curl -fSL`; GitHub Actions are pinned to commit SHAs. The exceptions are
`shellcheck`, which comes from the runner's apt repository, and the Semgrep
Python environment: `.github/semgrep-requirements.txt` pins Semgrep itself but
its transitive dependencies are allowed to float. The single required
branch-protection check is **CI success**, an aggregator that fails unless every
gate succeeded (intentionally skipped jobs, such as dependency review on pushes,
are allowed).

The pipeline runs on pushes, pull requests, a nightly schedule and manual
`workflow_dispatch`; documentation-only changes are still verified so the
required `CI success` check is always posted. Push and PR runs for the same
branch share a concurrency group, and in-progress runs are only cancelled off
`master`. Test, coverage, static-analysis, SBOM and security reports are
uploaded as artifacts. Additional verify gates cover configuration drift
(`.env.example`), context-path SEO/rate-limit behavior, the optional Kafka
consumer context, and the release Docker build context. Pushing a `v*` tag runs
`.github/workflows/release.yml`, which refuses to publish unless the tag matches
the Maven version (no `-SNAPSHOT`), the tagged commit has a successful
`CI success` check, and its own full `verify` build and release-readiness checks
pass. It builds the image from that verified jar (not a separate in-Docker
build), generates a CycloneDX SBOM for that jar, attests both the jar and the
image, and creates a GitHub Release. The release readiness check
(`./scripts/lint-infra.sh --release-check`) also fails unless `SECURITY.md`
documents GitHub private vulnerability reporting and the ingress contains no
literal example-domain host.
