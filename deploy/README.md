# Cloud deployment

## Container image

Build the production image:

```bash
docker build -t camel-kafka-publisher:1.0.0 .
```

The image runs as a non-root user, uses the container-aware JVM memory defaults,
exits on `OutOfMemoryError`, carries OCI labels and defines a `HEALTHCHECK`
against the application port.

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
- Kafka: `localhost:9092` from the host, `kafka:9092` inside the compose
  network. The broker exposes two listeners because a single advertised
  address cannot be valid both inside and outside the containers.
- Prometheus: internal to the compose network; add a port-forward or a
  temporary `ports` mapping if you need the UI locally.

Kafka topics are created by the `kafka-init` service. The app uses
`ALLOWED_TOPIC_PATTERN` to reject arbitrary topic names.

## Kubernetes

1. Build and push the image, then update the image in
   `deploy/kubernetes/deployment.yaml`.
2. Edit `deploy/kubernetes/secret.example.yaml` with real credentials and Kafka
   SASL settings, then apply it as `camel-kafka-secrets`.
3. Update the host and TLS secret in `deploy/kubernetes/ingress.yaml`.
4. Point `KAFKA_BROKERS` in `deploy/kubernetes/configmap.yaml` at your managed
   Kafka bootstrap endpoint.
5. Apply:

```bash
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl apply -f deploy/kubernetes/secret.example.yaml
kubectl apply -k deploy/kubernetes
```

The deployment runs the `prod` Spring profile, which:

- disables Swagger UI and OpenAPI endpoints,
- requires explicit admin/publisher credentials,
- disables metric reset,
- uses a Kafka DLQ topic,
- exposes only health and Prometheus Actuator endpoints,
- enables request rate limiting and strict topic validation.

Readiness includes an actual Kafka metadata check via `AdminClient`. Liveness
only checks the application process. The deployment has CPU/memory limits,
rolling updates with `maxUnavailable: 0`, a PDB, topology spreading and a
NetworkPolicy.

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
