import http from "k6/http";
import { check } from "k6";

const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1:8000";
const API_KEY = __ENV.API_KEY;
const PATH = "/v1/datasets/awards?limit=100";
const OUTPUT = __ENV.OUTPUT || ".verify/bench-smoke.json";

export const options = {
  scenarios: {
    smoke: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 20),
      timeUnit: "1s",
      duration: __ENV.DURATION || "15s",
      preAllocatedVUs: 10,
      maxVUs: 50,
    },
  },
};

export function setup() {
  if (!API_KEY) {
    throw new Error("set API_KEY to a key of a plan that may read awards");
  }
}

export default function () {
  const reply = http.get(`${BASE_URL}${PATH}`, {
    headers: { Authorization: `Bearer ${API_KEY}` },
    tags: { name: "GET /v1/datasets/awards" },
  });
  check(reply, { "status is 200": (r) => r.status === 200 });
}

export function handleSummary(data) {
  const duration = data.metrics.http_req_duration.values;
  const summary = {
    route: "GET /v1/datasets/awards",
    requests: data.metrics.http_reqs.values.count,
    failed_rate: data.metrics.http_req_failed.values.rate,
    p95_ms: duration["p(95)"],
    p50_ms: duration.med,
    max_ms: duration.max,
    gate: null,
  };
  return { [OUTPUT]: JSON.stringify(summary, null, 2) + "\n" };
}
