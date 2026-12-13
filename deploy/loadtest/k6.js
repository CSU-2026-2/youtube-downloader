import http from 'k6/http';
import { check, sleep, fail } from 'k6';

const BASE = __ENV.BASE_URL || 'https://team3.kubepractice.ru';
const SCENARIO = __ENV.SCENARIO || 'read';
const VIDEOS = (__ENV.VIDEOS || 'jNQXAC9IVRw,dQw4w9WgXcQ').split(',');
const BITRATES = [128, 192, 256, 320];
const RATE = Number(__ENV.RATE || 30);

const scenarios = {
  read: {
    executor: 'ramping-arrival-rate',
    exec: 'read',
    startRate: 5,
    timeUnit: '1s',
    preAllocatedVUs: 50,
    maxVUs: 200,
    stages: [
      { duration: '1m', target: RATE },
      { duration: '3m', target: RATE },
      { duration: '1m', target: 0 },
    ],
  },
  queue: {
    executor: 'per-vu-iterations',
    exec: 'queue',
    vus: 1,
    iterations: 1,
  },
};

export const options = {
  scenarios: { [SCENARIO]: scenarios[SCENARIO] },
  thresholds: SCENARIO === 'read'
    ? { http_req_failed: ['rate<0.05'], http_req_duration: ['p(95)<1000'] }
    : {},
};

function headers(token) {
  return { headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' } };
}

function create(token, video, bitrate) {
  const res = http.post(`${BASE}/api/v1/jobs`,
    JSON.stringify({ url: `https://www.youtube.com/watch?v=${video}`, bitrate }), headers(token));
  check(res, { 'job accepted': (r) => r.status === 200 || r.status === 202 });
  return res.status < 300 ? res.json() : null;
}

export function setup() {
  const res = http.post(`${BASE}/api/v1/auth/token`);
  if (res.status !== 200) fail(`token: ${res.status}`);
  const token = res.json('token');
  if (SCENARIO !== 'read') return { token };

  const job = create(token, VIDEOS[0], 320);
  if (!job) fail('cannot create seed job');
  for (let i = 0; i < 60 && job.status !== 'completed'; i++) {
    sleep(2);
    const r = http.get(`${BASE}/api/v1/jobs/${job.id}`, headers(token));
    if (r.json('status') === 'failed') fail(`seed job failed: ${r.json('error')}`);
    if (r.json('status') === 'completed') return { token, id: job.id };
  }
  return { token, id: job.id };
}

export function read(data) {
  const h = headers(data.token);
  const r = Math.random();
  let res;
  if (r < 0.6) res = http.get(`${BASE}/api/v1/jobs/${data.id}`, h);
  else if (r < 0.9) res = http.get(`${BASE}/api/v1/jobs?limit=20`, h);
  else res = http.get(`${BASE}/api/v1/jobs/${data.id}/download`, h);
  check(res, { 'status 200': (x) => x.status === 200 });
}

export function queue(data) {
  let n = 0;
  for (const v of VIDEOS) {
    for (const b of BITRATES) {
      const job = create(data.token, v, b);
      if (job) {
        n++;
        console.log(`${job.id} ${v} ${b}kbps ${job.status}`);
      }
      sleep(1.1);
    }
  }
  console.log(`queued ${n} jobs`);
}
