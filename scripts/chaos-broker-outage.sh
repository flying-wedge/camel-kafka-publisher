#!/usr/bin/env bash
#
# Chaos test: stop Kafka, verify publishes fail fast (circuit breaker/bulkhead)
# instead of hanging for the delivery timeout, then restart Kafka.
#
# Run against a started Compose stack: make up && make chaos
#
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
MANAGEMENT_URL="${MANAGEMENT_URL:-http://localhost:8081}"
SMOKE_USER="${SMOKE_USER:-user}"
SMOKE_PASS="${SMOKE_PASS:-user123}"
READY_TIMEOUT="${READY_TIMEOUT:-120}"
# Publish requests must fail well below the 55 s ingress/proxy timeout. The
# curl deadline is deliberately higher than the latency assertion so a slow
# response produces a clear message instead of an empty result.
CURL_MAX_TIME="${CURL_MAX_TIME:-20}"
# The producer max.block.ms is 10 s; allow a small scheduling/HTTP overhead
# while remaining far below the 55 s ingress timeout.
MAX_LATENCY_SECONDS="${MAX_LATENCY_SECONDS:-15}"

fail() {
    printf '[chaos] FAIL: %s\n' "$*" >&2
    exit 1
}

KAFKA_STOPPED=0
cleanup() {
    if [[ "${KAFKA_STOPPED}" == "1" ]]; then
        echo '[chaos] WARNING: restoring Kafka after an aborted run' >&2
        docker compose start kafka >/dev/null 2>&1 \
            || echo '[chaos] WARNING: could not restart Kafka' >&2
    fi
}
trap cleanup EXIT

publish() {
    local result
    result="$(curl -sS -o /dev/null -w '%{http_code} %{time_total}\n' \
        --max-time "${CURL_MAX_TIME}" \
        -u "${SMOKE_USER}:${SMOKE_PASS}" \
        -H 'Content-Type: application/json' \
        -d '{"eventType":"CHAOS_TEST","topic":"events.orders","payload":{"ok":true}}' \
        "${BASE_URL}/api/v1/events/publish")" \
        || fail "publish request failed (transport error or no response within ${CURL_MAX_TIME}s)"
    [[ "${result}" =~ ^[0-9]{3}[[:space:]][0-9.]+$ ]] \
        || fail "unexpected publish result: '${result}'"
    printf '%s\n' "${result}"
}

printf '[chaos] waiting for application readiness\n'
readiness_deadline=$((SECONDS + READY_TIMEOUT))
until grep -q '"status":"UP"' <<<"$(curl -fsS "${MANAGEMENT_URL}/actuator/health/readiness" 2>/dev/null)"; do
    (( SECONDS < readiness_deadline )) || fail "application did not become ready within ${READY_TIMEOUT}s"
    sleep 2
done

printf '[chaos] stopping kafka\n'
docker compose stop kafka >/dev/null
KAFKA_STOPPED=1

printf '[chaos] waiting for the broker outage to be detected\n'
# The first publish can still succeed before the client notices the stopped
# broker, so wait for the observable 503 state before asserting strictly.
outage_deadline=$((SECONDS + 45))
detected=0
while (( SECONDS < outage_deadline )); do
    result="$(publish)"
    code="${result%% *}"
    printf '[chaos] probing outage: %s\n' "${result}"
    if [[ "${code}" == "503" ]]; then
        detected=1
        break
    fi
    [[ "${code}" == "200" ]] || fail "expected 200 or 503 while the broker stops, got ${code}"
    sleep 1
done
(( detected == 1 )) || fail "broker outage was not detected within 45s"

printf '[chaos] publishing during the outage\n'
for attempt in 1 2 3 4 5 6; do
    result="$(publish)"
    printf '[chaos] attempt %s: %s\n' "${attempt}" "${result}"
    code="${result%% *}"
    seconds="${result##* }"
    [[ "${code}" == "503" ]] || fail "expected 503 during outage, got ${code}"
    # Requests must fail below the ingress/proxy timeout (55 s).
    awk -v value="${seconds}" -v limit="${MAX_LATENCY_SECONDS}" \
        'BEGIN { exit !(value < limit) }' \
        || fail "request took ${seconds}s, expected less than ${MAX_LATENCY_SECONDS}s (proxy timeout is 55s)"
done

printf '[chaos] restarting kafka\n'
docker compose start kafka >/dev/null
KAFKA_STOPPED=0
deadline=$((SECONDS + READY_TIMEOUT))
until curl -fsS "${BASE_URL}/api/v1/observability/health" >/dev/null 2>&1 \
    || curl -fsS "${BASE_URL}/admin/api/metrics" -u "${SMOKE_USER}:${SMOKE_PASS}" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || fail "application did not recover within ${READY_TIMEOUT}s"
    sleep 2
done

printf '[chaos] waiting for circuit recovery and publishing again\n'
recovery_deadline=$((SECONDS + 90))
result=""
while (( SECONDS < recovery_deadline )); do
    result="$(publish)"
    printf '[chaos] recovery attempt: %s\n' "${result}"
    [[ "${result%% *}" == "200" ]] && break
    sleep 5
done
[[ "${result%% *}" == "200" ]] || fail "expected 200 after recovery, got ${result%% *}"

printf '[chaos] passed: fail-fast and recovery verified\n'
