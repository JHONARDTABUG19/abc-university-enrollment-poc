import http from 'k6/http';
import { check } from 'k6';

// ADD Section 9.4 TC-02 & TC-05: 3x Surge Test (1,500 RPS)
export const options = {
  scenarios: {
    surge_load: {
      executor: 'constant-arrival-rate',
      rate: 1500,
      timeUnit: '1s',
      duration: '20s',
      preAllocatedVUs: 250,
      maxVUs: 600,
    },
  },
};

export default function () {
  const res = http.get('http://localhost:8000/api/v1/sections');
  check(res, { 'no 5xx cascading failures': (r) => r.status < 500 });
}
