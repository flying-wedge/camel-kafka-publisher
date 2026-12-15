# Cloud deployment

## Container image

Build the production image:

```bash
docker build -t camel-kafka-publisher:1.0.0 .
```

The image runs as UID/GID 999, uses `MaxRAMPercentage=65`, exits on
`OutOfMemoryError`, carries OCI labels and defines a `HEALTHCHECK` against
`/actuator/health/readiness` on the management port 8081. Bases are pinned by
digest; replace the image tag in Kubernetes with an immutable digest. The
runtime base also applies Ubuntu security updates at build time, so refresh the
pinned runtime digest and rebuild when upstream publishes base-image fixes.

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
- Management/Actuator: `http://127.0.0.1:8081` (bound to loopback only)
- Prometheus UI: `http://127.0.0.1:9090`
- Kafka: `localhost:9092` from the host, `kafka:9092` inside the compose
  network. The broker exposes two listeners because a single advertised
  address cannot be valid both inside and outside the containers.

Kafka topics are created by the `kafka-init` service. The app uses
`ALLOWED_TOPIC_PATTERN` to reject arbitrary topic names.

## Kubernetes

Prerequisites: `kubectl`, `kustomize` (or a `kubectl` with built-in Kustomize),
`crane` (to resolve a tag to a digest), `envsubst` (GNU gettext; package
`gettext-base` on Debian/Ubuntu) and a secret manager that can create the
`camel-kafka-secrets` Secret.

`deploy/kubernetes/ingress.yaml` is an envsubst template: both the TLS host and
the rule host are `${INGRESS_HOST}`, and the file carries the required
`# templated-with: envsubst` marker. Kustomize does not expand environment
variables, so render the ingress before applying. Do **not** replace the
template with a real hostname in the committed manifest, and do not commit a
rendered copy.

1. Build and push the image, then pin its **immutable digest** with Kustomize's
   `images` transformer. The default `image:` in `deployment.yaml`
   (`camel-kafka-publisher:1.0.0`) matches the local `docker build` above and is
   only suitable for a local cluster:

   ```bash
   export IMAGE="ghcr.io/<owner>/<repo>:<tag>"
   export DIGEST="$(crane digest "${IMAGE}")"
   (
     cd deploy/kubernetes
     kustomize edit set image camel-kafka-publisher="${IMAGE%:*}@${DIGEST}"
   )
   kubectl kustomize deploy/kubernetes   # inspect; host still shows ${INGRESS_HOST}
   ```

   Equivalently, edit `deploy/kubernetes/kustomization.yaml` directly:

   ```yaml
   images:
     - name: camel-kafka-publisher
       newName: ghcr.io/<owner>/<repo>
       digest: sha256:<64 hex from crane digest>
   ```

   The ConfigMap is generated from `configmap.properties`. Kustomize appends a
   content hash to its name and rewrites the Deployment's `configMapRef`, so a
   config change rolls the pods on the next apply — there is no hand-maintained
   `checksum/config` annotation to update.

   `scripts/lint-infra.sh` rejects literal `replace-with-` values, all-zero
   `sha256:` digests, `your-org/` placeholders and literal example domains in
   deployable manifests, and requires a **per-file**
   `# templated-with: envsubst` marker for any `${...}` token. Files named
   `*.example.yaml` are documentation and are exempt from the placeholder check.
   `ALLOW_DEPLOY_PLACEHOLDERS=1 make lint` is an explicit escape hatch for
   linting raw template sources only.
2. Create `camel-kafka-secrets` from External Secrets, Sealed Secrets or a CSI
   secret store. **`secret.example.yaml` is documentation only: never apply
   it.** Its `replace-with-*` values are deliberately non-deployable and the
   application rejects them at startup outside local/dev profiles.
3. Create or refresh the `camel-kafka-tls` TLS secret for the public hostname.
   The ingress references it by name; never commit certificate material.
4. Point `KAFKA_BROKERS` in `deploy/kubernetes/configmap.properties` at your
   managed Kafka bootstrap endpoint and set `TRUSTED_PROXY_RANGES` to the
   ingress CIDRs.
5. Set `INGRESS_HOST` and apply. The command below renders the ingress into a
   temporary copy of the kustomization, so `kubectl apply -k` sees a concrete
   host while the tracked template stays unchanged:

   ```bash
   export INGRESS_HOST="events.your-company.com"   # replace with your public DNS name
   : "${INGRESS_HOST:?set INGRESS_HOST to the public DNS name}"
   render_dir="$(mktemp -d)"
   trap 'rm -rf "${render_dir}"' EXIT
   cp -R deploy/kubernetes/. "${render_dir}/"
   envsubst '${INGRESS_HOST}' < deploy/kubernetes/ingress.yaml \
     > "${render_dir}/ingress.yaml"
   kubectl apply -k "${render_dir}"
   ```

   The equivalent non-mutating pipeline, if you prefer not to stage a copy:

   ```bash
   kubectl kustomize deploy/kubernetes \
     | envsubst '${INGRESS_HOST}' \
     | kubectl apply -f -
   ```

   Both forms expand only `${INGRESS_HOST}`. The ingress is invalid without a
   real hostname, so an unset or empty value fails closed instead of deploying
   a placeholder. The Namespace is part of the kustomization, so no separate
   namespace apply is needed.

The deployment runs the `prod` Spring profile, which:

- disables Swagger UI and OpenAPI endpoints,
- requires explicit, non-default admin/publisher credentials,
- disables metric reset,
- uses a Kafka DLQ topic with a best-effort local fallback (lost on pod eviction),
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

### Session affinity and shared state

The ingress sets nginx cookie affinity (`affinity: cookie`,
`affinity-mode: persistent`) with an HttpOnly, Secure, `SameSite=Lax` cookie
scoped to `/` and a 30-minute lifetime. A browser therefore stays on the same
replica for the life of its dashboard session instead of being routed randomly
across replicas on every request.

This is **not** shared session storage. Spring Security sessions, idempotency,
rate limiting and login lockout remain in-memory and per pod. A rolling update,
eviction or scale event can still log users out or reset those counters. Use
Spring Session backed by Redis/DB (and shared idempotency/lockout stores) if
sessions or those limits must survive across replicas.

### Secrets

Preferred options:

1. External Secrets Operator syncing Vault/AWS/GCP/Azure secrets.
2. Sealed Secrets with encrypted manifests committed.
3. Cloud CSI secret-store driver.

Rotate secrets on a schedule and after any suspected exposure. The committed
`secret.example.yaml` is documentation only; it contains no real credential
values and must never be applied.

`SECURITY.md` and the residual-risk table in the main README describe accepted
limitations (per-replica idempotency/lockout/sessions, local DLQ fallback,
optional OIDC).

## Required secrets

At minimum, provide:

- `APP_SECURITY_ADMIN_USERNAME`
- `APP_SECURITY_ADMIN_PASSWORD`
- `APP_SECURITY_USER_USERNAME`
- `APP_SECURITY_USER_PASSWORD`
- `KAFKA_SASL_JAAS_CONFIG` using
  `org.apache.kafka.common.security.scram.ScramLoginModule` for
  `SCRAM-SHA-512` over `SASL_SSL`

Use External Secrets, Vault, AWS Secrets Manager or your cloud secret manager
instead of committing the example secret. Keep `KAFKA_SASL_MECHANISM` in
`configmap.properties` set to `SCRAM-SHA-512` and rotate the SCRAM credentials
regularly.

### Audit and security logs

Application logs are structured JSON on stdout, including the `security.audit`
logger and authentication failure/lockout events. Ship stdout to an
append-only log platform or SIEM with an explicit retention period, and alert on
repeated login failures, lockouts, `429` spikes, CSRF failures and DLQ replay
requests. Kubernetes pod logs alone are not a durable audit trail.

## Kafka

For production, use a managed or highly available Kafka cluster:

- replication factor 3,
- min in-sync replicas 2,
- SASL_SSL with SCRAM-SHA-512 and ACLs,
- pre-created topics and DLQ,
- Schema Registry if event schemas are managed.

The service currently publishes JSON envelopes; add Avro/Protobuf and a Schema
Registry before enforcing strict producer schemas.
