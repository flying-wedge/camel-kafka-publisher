# Cloud deployment

## Container image

Build the production image:

```bash
docker build -t camel-kafka-publisher:1.0.0 .
```

The image runs as UID/GID 999, uses `MaxRAMPercentage=65`, exits on
`OutOfMemoryError`, carries OCI labels and defines a `HEALTHCHECK` against
`/actuator/health/readiness` on the management port 8081. Bases are pinned by
digest; replace the image tag in Kubernetes with an immutable digest.

## Local stack

```bash
docker compose up --build
```

or:

```bash
make up
make smoke
```

`make smoke` runs `scripts/smoke-test.sh`, which waits for readiness, publishes
an event, consumes it from Kafka and verifies the Prometheus scrape target.

Services:

- App: `http://localhost:8080`
- Management/Prometheus: `http://127.0.0.1:8081` (bound to loopback only)
- Prometheus UI: `http://127.0.0.1:9090`
- Kafka: `localhost:9092` from the host, `kafka:9092` inside the compose
  network. The broker exposes two listeners because a single advertised
  address cannot be valid both inside and outside the containers.

Kafka topics are created by the `kafka-init` service. The app uses
`ALLOWED_TOPIC_PATTERN` to reject arbitrary topic names.

## Kubernetes

1. Build and push the image. Pin the immutable digest in
   `deploy/kubernetes/deployment.yaml` (`image: ghcr.io/...@sha256:...`) and set
   `checksum/config` to the ConfigMap hash in CI. The committed
   `deployment.yaml` is an explicitly marked envsubst template; render it before
   applying:

   ```bash
   export IMAGE_REF="ghcr.io/<owner>/<repo>@$(crane digest ghcr.io/<owner>/<repo>:<tag>)"
   export CONFIG_HASH="$(sha256sum deploy/kubernetes/configmap.yaml | cut -d' ' -f1)"
   envsubst '${IMAGE_REF} ${CONFIG_HASH}' \
     < deploy/kubernetes/deployment.yaml > /tmp/deployment.rendered.yaml
   kubectl apply -f /tmp/deployment.rendered.yaml
   ```

   `scripts/lint-infra.sh` rejects literal `replace-with-config-hash`, all-zero
   `sha256:` digests and `ghcr.io/your-org/` placeholders in any manifest, and
   rejects unmarked `${...}` tokens. The release workflow publishes the image
   digest; use that output for `IMAGE_REF`. `ALLOW_DEPLOY_PLACEHOLDERS=1 make lint`
   is an explicit escape hatch for linting raw template sources only.
2. Create `camel-kafka-secrets` from External Secrets, Sealed Secrets or a CSI
   secret store. `secret.example.yaml` is a template only; never commit real
   values.
3. Update the host and TLS secret in `deploy/kubernetes/ingress.yaml`.
4. Point `KAFKA_BROKERS` in `deploy/kubernetes/configmap.yaml` at your managed
   Kafka bootstrap endpoint and set `TRUSTED_PROXY_RANGES` to the ingress
   CIDRs.
5. Apply:

```bash
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl apply -f deploy/kubernetes/secret.example.yaml
kubectl apply -k deploy/kubernetes
```

The deployment runs the `prod` Spring profile, which:

- disables Swagger UI and OpenAPI endpoints,
- requires explicit, non-default admin/publisher credentials,
- disables metric reset,
- uses a Kafka DLQ topic with a durable local fallback,
- exposes health and Prometheus only on the dedicated management port 8081,
- enables request rate limiting, login lockout and strict topic validation.

Readiness checks every Camel route plus cached Kafka metadata; liveness checks
the process. The deployment uses UID/GID 999, a read-only root filesystem, a
restricted Pod Security namespace, a 60-second termination grace period with a
10-second preStop drain, CPU/memory limits, rolling updates with
`maxUnavailable: 0`, a PDB, topology spreading, a PriorityClass and a
NetworkPolicy. Kafka egress on 9092/9093/9094 and OTLP 4318 are explicitly
allowed; kubelet probe source ranges are documented inline and should be
narrowed to your node CIDRs.

### Management port

`/actuator/**` is **not** exposed by the ingress. Only the `http` service port
(8080) is referenced there. Prometheus uses `deploy/kubernetes/servicemonitor.yaml`
against the `management` port. Do not add an ingress path for `/actuator`.

### Secrets

Preferred options:

1. External Secrets Operator syncing Vault/AWS/GCP/Azure secrets.
2. Sealed Secrets with encrypted manifests committed.
3. Cloud CSI secret-store driver.

`SECURITY.md` and the residual-risk table in the main README describe accepted
limitations (per-replica idempotency/lockout, local DLQ fallback, optional
OIDC).

## Required secrets

At minimum, provide:

- `APP_SECURITY_ADMIN_USERNAME`
- `APP_SECURITY_ADMIN_PASSWORD`
- `APP_SECURITY_USER_USERNAME`
- `APP_SECURITY_USER_PASSWORD`
- `KAFKA_SASL_JAAS_CONFIG`

Use External Secrets, Vault, AWS Secrets Manager or your cloud secret manager
instead of committing the example secret.

## Kafka

For production, use a managed or highly available Kafka cluster:

- replication factor 3,
- min in-sync replicas 2,
- SASL_SSL and ACLs,
- pre-created topics and DLQ,
- Schema Registry if event schemas are managed.

The service currently publishes JSON envelopes; add Avro/Protobuf and a Schema
Registry before enforcing strict producer schemas.
