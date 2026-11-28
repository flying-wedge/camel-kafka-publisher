#!/usr/bin/env bash
#
# End-to-end smoke test for the local Docker Compose stack.
#
# Checks readiness, publishes an event through the REST API, reads it back from
# Kafka and verifies that Prometheus can scrape the application. It is used by
# the CI smoke job and can be run manually after `docker compose up -d`.
#
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
MANAGEMENT_URL="${MANAGEMENT_URL:-http://localhost:8081}"
SMOKE_USER="${SMOKE_USER:-user}"
SMOKE_PASS="${SMOKE_PASS:-user123}"
SMOKE_TOPIC="${SMOKE_TOPIC:-events.orders}"
READY_TIMEOUT="${READY_TIMEOUT:-120}"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-apachecamel}"
NETWORK="${COMPOSE_PROJECT}_default"
CORRELATION_ID="smoke-$(date +%s)-$$"

log() {
    printf '[smoke] %s\n' "$*"
}

fail() {
    printf '[smoke] FAIL: %s\n' "$*" >&2
    exit 1
}

log "waiting for readiness at ${MANAGEMENT_URL} (timeout ${READY_TIMEOUT}s)"
deadline=$((SECONDS + READY_TIMEOUT))
until curl -fsS "${MANAGEMENT_URL}/actuator/health/readiness" 2>/dev/null | grep -q '"status":"UP"'; do
    if (( SECONDS >= deadline )); then
        fail "readiness did not become UP within ${READY_TIMEOUT}s"
    fi
    sleep 2
done
log "readiness UP"

payload="{\"eventType\":\"SMOKE_TEST\",\"topic\":\"${SMOKE_TOPIC}\",\"key\":\"${CORRELATION_ID}\",\"source\":\"smoke-test\",\"payload\":{\"ok\":true}}"
response=$(curl -fsS -u "${SMOKE_USER}:${SMOKE_PASS}" \
    -H 'Content-Type: application/json' \
    -H "X-Correlation-ID: ${CORRELATION_ID}" \
    -d "${payload}" \
    "${BASE_URL}/api/v1/events/publish") || fail "publish request failed"

grep -q '"status":"SUCCESS"' <<<"${response}" || fail "publish was not successful: ${response}"
log "publish accepted"

if docker compose ps --status running kafka 2>/dev/null | grep -q 'kafka'; then
    log "waiting for ${CORRELATION_ID} on topic ${SMOKE_TOPIC}"
    consumed=""
    deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
        consumed=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
            --bootstrap-server kafka:9092 \
            --topic "${SMOKE_TOPIC}" \
            --from-beginning \
            --timeout-ms 3000 2>/dev/null | grep "${CORRELATION_ID}" || true)
        [[ -n "${consumed}" ]] && break
        sleep 1
    done
    [[ -n "${consumed}" ]] || fail "event ${CORRELATION_ID} was not found on ${SMOKE_TOPIC}"
    log "consume verified"
else
    log "kafka service not running in compose; skipping consume check"
fi

targets=$(docker run --rm --network "${NETWORK}" \
    alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc \
    wget -qO- http://camel-kafka-prometheus:9090/api/v1/targets 2>/dev/null || true)
if [[ -n "${targets}" ]]; then
    grep -q '"health":"up"' <<<"${targets}" || fail "prometheus target is not up"
    log "prometheus scrape verified"
else
    log "prometheus not reachable from ${NETWORK}; skipping scrape check"
fi

log "all checks passed (correlationId=${CORRELATION_ID})"
