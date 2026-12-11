// `lume bench` scenario: sync clients walking /v1/datasets/awards by cursor at
// a constant arrival rate. Each VU starts at a random point of the seeded
// range (updated_since), then follows next_cursor and starts over at the end.
// The summary is written as JSON to OUTPUT for `lume bench` to judge.
import http from "k6/http";
import { check, sleep } from "k6";

const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1:8000";
const API_KEY = __ENV.API_KEY;
const RATE = Number(__ENV.RATE || 200);
const DURATION_SECONDS = Number(__ENV.DURATION_SECONDS || 60);
const LIMIT = Number(__ENV.LIMIT || 100);
const START = Date.parse(__ENV.START || "2026-01-01T00:00:00Z");
const SPAN_SECONDS = Number(__ENV.SPAN_SECONDS || 1000);
const READY_SECONDS = Number(__ENV.READY_SECONDS || 60);
const OUTPUT = __ENV.OUTPUT || ".verify/bench-k6.json";
const ROUTE = "GET /v1/datasets/awards";

export const options = {
  scenarios: {
    sync: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: `${DURATION_SECONDS}s`,
      preAllocatedVUs: 50,
      maxVUs: 400,
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<200"],
    http_req_failed: ["rate<0.01"],
  },
  summaryTrendStats: ["avg", "min", "med", "max", "p(90)", "p(95)", "p(99)"],
};

const headers = { Authorization: `Bearer ${API_KEY}` };
let cursor = null;

export function setup() {
  if (!API_KEY) {
    throw new Error("set API_KEY to a key of a plan that may read awards");
  }
  for (let waited = 0; waited < READY_SECONDS; waited += 1) {
    const reply = http.get(`${BASE_URL}/v1/me`, { headers });
    if (reply.status === 200) {
      return;
    }
    sleep(1);
  }
  throw new Error(`the API at ${BASE_URL} did not answer /v1/me`);
}

function firstPage() {
  const offset = Math.floor(Math.random() * SPAN_SECONDS * 1000);
  const since = new Date(START + offset).toISOString();
  return `updated_since=${encodeURIComponent(since)}`;
}

export default function () {
  const position = cursor ? `cursor=${cursor}` : firstPage();
  const reply = http.get(
    `${BASE_URL}/v1/datasets/awards?limit=${LIMIT}&${position}`,
    { headers, tags: { name: ROUTE } },
  );
  const ok = check(reply, { "status is 200": (r) => r.status === 200 });
  if (!ok) {
    cursor = null;
    return;
  }
  const body = reply.json();
  cursor = body.has_more ? body.next_cursor : null;
}

export function handleSummary(data) {
  const duration = data.metrics.http_req_duration.values;
  const requests = data.metrics.http_reqs.values;
  const summary = {
    route: ROUTE,
    target_rate: RATE,
    duration_seconds: DURATION_SECONDS,
    iterations: data.metrics.iterations ? data.metrics.iterations.values.count : 0,
    limit: LIMIT,
    requests: requests.count,
    rate: requests.rate,
    failed_rate: data.metrics.http_req_failed.values.rate,
    dropped_iterations: data.metrics.dropped_iterations
      ? data.metrics.dropped_iterations.values.count
      : 0,
    p50_ms: duration.med,
    p95_ms: duration["p(95)"],
    p99_ms: duration["p(99)"],
    max_ms: duration.max,
  };
  return { [OUTPUT]: JSON.stringify(summary, null, 2) + "\n" };
}
