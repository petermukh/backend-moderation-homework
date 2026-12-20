import http from 'k6/http';
import { Rate } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const base = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const available = new Rate('available');
const fast = new Rate('fast');
const rate = Number(__ENV.RATE || 100);

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate', rate, timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.min(300, Math.ceil(rate * 0.4) + 10),
      maxVUs: 600,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    available: ['rate>=0.995'], fast: ['rate>=0.99'],
    http_req_failed: ['rate<=0.005'], dropped_iterations: ['count==0'],
  },
};

export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const res = http.post(`${base}/simple_predict?item_id=${id}`, null,
    {tags: {name: 'POST /simple_predict'}, timeout: '8s'});
  available.add(res.status > 0 && res.status < 500);
  fast.add(res.status > 0 && res.timings.duration <= 400);
}
