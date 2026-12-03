/*
 * Optional k6 load/soak probe for the publishing API.
 *
 * Usage:
 *   k6 run -e BASE_URL=http://localhost:8080 scripts/load-test.js
 *
 * The script is intentionally not part of the default CI build because it
 * needs a running Kafka broker and a k6 binary. Use it as a nightly or
 * pre-production gate.
 */
import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  scenarios: {
    steady_publish: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 4),
      duration: __ENV.DURATION || '60s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<1500'],
  },
};

const baseUrl = __ENV.BASE_URL || 'http://localhost:8080';
const user = __ENV.SMOKE_USER || 'user';
const pass = __ENV.SMOKE_PASS || 'user123';
const topic = __ENV.SMOKE_TOPIC || 'events.orders';

export default function () {
  const correlationId = `load-${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    eventType: 'LOAD_TEST',
    topic,
    key: correlationId,
    source: 'k6-load-test',
    payload: { ok: true, vu: __VU, iteration: __ITER },
  });
  const response = http.post(`${baseUrl}/api/v1/events/publish`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Correlation-ID': correlationId,
    },
    auth: `${user}:${pass}`,
  });
  check(response, {
    'publish accepted': (r) => r.status === 200,
  });
  sleep(0.25);
}
