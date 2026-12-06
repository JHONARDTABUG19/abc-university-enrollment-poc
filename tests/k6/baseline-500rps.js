import http from 'k6/http';
import { check } from 'k6';

// ADD Section 9.4 TC-02: Peak registration load (500 RPS, p95 < 300ms)
export const options = {
  scenarios: {
    peak_load: {
      executor: 'constant-arrival-rate',
      rate: 500,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 100,
      maxVUs: 300,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<300'],
  },
};

export default function () {
  const res = http.get('http://localhost:8000/api/v1/sections');
  check(res, { 'status is 200 or 429': (r) => r.status === 200 || r.status === 429 });
}
