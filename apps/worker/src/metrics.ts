import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from "prom-client";
export const registry = new Registry();
const registers = [registry];
collectDefaultMetrics({ register: registry });
const buckets = [
  0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
];
export const tasks = new Counter({
  name: "flow_tasks_total",
  help: "Worker transitions by step type and resulting state",
  labelNames: ["type", "status"],
  registers,
});
export const dispatch = new Histogram({
  name: "flow_dispatch_seconds",
  help: "Time from eligibility to worker claim, database clock",
  buckets,
  registers,
});
export const duration = new Histogram({
  name: "flow_duration_seconds",
  help: "Action execution wall time excluding completion transaction",
  buckets,
  labelNames: ["type"],
  registers,
});
export const active = new Gauge({
  name: "flow_active_tasks",
  help: "Locally active leases",
  registers,
});
export const lost = new Counter({
  name: "flow_lease_losses_total",
  help: "Attempts with unconfirmed lease renewal or rejected completion",
  registers,
});
export const lag = new Gauge({
  name: "flow_consumer_lag",
  help: "Offset distance to observed batch high watermark after processing",
  labelNames: ["partition"],
  registers,
});
export const malformed = new Counter({
  name: "flow_malformed_total",
  help: "Malformed Kafka notifications sent to quarantine",
  registers,
});
