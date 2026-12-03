# Postman collection

Import these two files into Postman:

- `postman/camel-kafka-publisher.postman_collection.json`
- `postman/camel-kafka-publisher.postman_environment.json`

Select the **Camel Kafka Publisher - Local** environment, then start the
application and run **Send** on a request or use **Run collection**.

## Base URL

The environment defaults to `http://localhost:8080`.

## Publishing prerequisite

The middleware needs a reachable Kafka broker. By default it uses
`localhost:9092`; override it when starting the application:

```bash
KAFKA_BROKERS=broker-a:9092,broker-b:9092 ./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

If Kafka is unavailable, the publish request returns HTTP `503` with a
structured `PublishResponse` containing `"status": "FAILED"`.

## Folders

| Folder | Purpose |
| :--- | :--- |
| `01 - Health and Documentation` | Public health, Actuator health, OpenAPI JSON, Swagger UI, Prometheus |
| `02 - Publish Events` | Single order/payment/default-topic events, batch publishing, 400/401 demos |
| `03 - Admin and Observability` | Metrics, observability snapshot, reset, 403 demo |

The collection stores the most recent `correlationId` in
`lastCorrelationId`, which can be reused in follow-up requests or searches.

## Swagger / OpenAPI

When the application is running:

- Swagger UI: `http://localhost:8080/swagger-ui.html`
- OpenAPI JSON: `http://localhost:8080/v3/api-docs`

Use the **Authorize** button in Swagger UI with either `admin/admin123` or
`user/user123`.
