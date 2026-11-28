#!/usr/bin/env bash
#
# Chaos test: stop Kafka, verify publishes fail fast (circuit breaker/bulkhead)
# instead of hanging for the delivery timeout, then restart Kafka.
#
# Run against a started Compose stack: make up && make chaos
#
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
SMOKE_USER="${SMOKE_USER:-user}"
SMOKE_PASS="${SMOKE_PASS:-user123}"
READY_TIMEOUT="${READY_TIMEOUT:-120}"

fail() {
    printf '[chaos] FAIL: %s\n' "$*" >&2
    exit 1
}

publish() {
    curl -sS -o /dev/null -w '%{http_code} %{time_total}\n' --max-time 55 \
        -u "${SMOKE_USER}:${SMOKE_PASS}" \
        -H 'Content-Type: application/json' \
        -d '{"eventType":"CHAOS_TEST","topic":"events.orders","payload":{"ok":true}}' \
        "${BASE_URL}/api/v1/events/publish" || true
}

printf '[chaos] stopping kafka\n'
docker compose stop kafka >/dev/null

printf '[chaos] publishing during the outage\n'
for attempt in 1 2 3 4 5 6; do
    result="$(publish)"
    printf '[chaos] attempt %s: %s\n' "${attempt}" "${result}"
    code="${result%% *}"
    seconds="${result##* }"
    [[ "${code}" == "503" ]] || fail "expected 503 during outage, got ${code}"
    # Requests must fail below the ingress/proxy timeout.
    awk -v value="${seconds}" 'BEGIN { exit !(value < 55) }' \
        || fail "request took ${seconds}s, close to the proxy timeout"
done

printf '[chaos] restarting kafka\n'
docker compose start kafka >/dev/null
deadline=$((SECONDS + READY_TIMEOUT))
until curl -fsS "${BASE_URL}/admin/api/metrics" -u "${SMOKE_USER}:${SMOKE_PASS}" >/dev/null 2>&1 \
    || curl -fsS "${BASE_URL}/api/v1/observability/health" >/dev/null 2>&1; do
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
