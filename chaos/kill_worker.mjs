import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHmac, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

const admin = process.env.ADMIN_TOKEN;
const secret = process.env.WEBHOOK_SECRET;
assert.ok(admin && secret, "Use bash chaos/kill_worker_test.sh");
const endpoint = "http://127.0.0.1:8090";
const size = 500;
const uuid = (value) => {
  assert.match(value, /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/);
  return value;
};

const docker = (...args) =>
  execFileSync("docker", args, {
    timeout: 30000,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  }).trim();
const compose = (...args) => docker("compose", "-f", "compose.yaml", ...args);
const host =
  process.env.DOCKER_HOST ||
  docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}");
assert.match(
  host,
  /^(?:unix|npipe):\/\//,
  "This chaos test requires a local Docker engine",
);
const container = compose("ps", "-q", "worker");
assert.match(
  container,
  /^[0-9a-f]{12,64}$/,
  "Run exactly one worker in the local stack",
);
const inspect = (field) =>
  docker("inspect", "-f", "{{.State." + field + "}}", container);
assert.equal(inspect("Running"), "true");

function sql(query) {
  const wrapped = "SELECT row_to_json(q) FROM (" + query + ") q";
  const body = compose(
    "exec",
    "-T",
    "postgres",
    "psql",
    "-XAtq",
    "-v",
    "ON_ERROR_STOP=1",
    "-U",
    "flow",
    "-d",
    "flow",
    "-c",
    wrapped,
  );
  return body ? JSON.parse(body) : null;
}
async function waitFor(name, poll, limitMs = 60000) {
  const end = performance.now() + limitMs;
  do {
    const value = poll();
    if (value) return value;
    await sleep(250);
  } while (performance.now() < end);
  throw new Error(name + " timed out after " + limitMs + "ms");
}
async function post(
  path,
  body,
  expected,
  headers = { Authorization: "Bearer " + admin },
) {
  const response = await fetch(endpoint + path, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    redirect: "error",
    body,
    signal: AbortSignal.timeout(45000),
  });
  assert.equal(
    response.status,
    expected,
    "unexpected HTTP " + response.status + " on " + path,
  );
  const result = await response.json();
  return uuid(result.id);
}
function workflow(path) {
  return post(
    "/api/workflows",
    JSON.stringify({
      name: "Chaos " + randomUUID().slice(0, 8),
      steps: [
        { id: "start", type: "webhook_trigger", next: "send" },
        { id: "send", type: "http_action", timeoutMs: 10000, path },
      ],
    }),
    201,
  );
}
function trigger(workflowId, input) {
  const raw = JSON.stringify(input),
    key = randomUUID(),
    ts = String(Math.floor(Date.now() / 1000));
  const mac = createHmac("sha256", secret)
    .update([ts, workflowId, key, raw].join("."))
    .digest("hex");
  return post("/hooks/" + workflowId, raw, 202, {
    "Idempotency-Key": key,
    "X-Timestamp": ts,
    "X-Signature": mac,
  });
}

// Interrupt an already committed effect while the receiver deliberately delays its response.
// The first delivery and the subsequent redelivery must hit the same idempotency record.
async function crash(workflowId) {
  const victim = await waitFor("in-flight delivery", () =>
    sql(`
    SELECT t.id, t.lease_token FROM tasks t
    JOIN effects e ON t.id=e.effect_key JOIN runs r ON t.run_id=r.id
    WHERE r.workflow_id='${workflowId}' AND t.step_id='send' AND t.attempts=1
      AND t.status='running' AND r.payload->>'delayMs'='5000'
      AND e.created_at>clock_timestamp()-interval '2 seconds'
    ORDER BY e.created_at DESC LIMIT 1`),
  );
  const id = uuid(victim.id);
  assert.ok(victim.lease_token);
  const at = performance.now();
  try {
    compose("kill", "-s", "SIGKILL", "worker");
    assert.equal(inspect("ExitCode"), "137", "expected a SIGKILL exit status");
    const after = sql(`SELECT status,lease_token FROM tasks WHERE id='${id}'`);
    assert.equal(after.status, "running", "kill missed the in-flight lease");
    assert.equal(
      after.lease_token,
      victim.lease_token,
      "another owner took the lease before the kill",
    );
  } finally {
    compose("start", "worker");
  }
  const claim = await waitFor(
    "redelivery after unacknowledged effect",
    () =>
      sql(`
    SELECT attempts,(SELECT count(*) FROM deliveries WHERE effect_key=t.id) AS deliveries,
      (SELECT count(*) FROM effects WHERE effect_key=t.id) AS effects
    FROM tasks t WHERE t.id='${id}' AND t.status='completed'`),
    120000,
  );
  assert.ok(claim.attempts >= 2 && claim.deliveries >= 2);
  assert.equal(claim.effects, 1);
  return {
    signal: "SIGKILL",
    exit_code: 137,
    ...claim,
    recovery_ms: Math.round(performance.now() - at),
  };
}

async function verifyReplay() {
  const workflowId = await workflow("/sink/flaky");
  const run = await trigger(workflowId, {});
  const dead = await waitFor("retry exhaustion", () =>
    sql(`
    SELECT t.id,t.attempts,t.error FROM dlq d JOIN tasks t ON t.id=d.task_id
    JOIN runs r ON t.run_id=r.id WHERE t.run_id='${run}' AND t.status='failed' AND r.status='failed'
    AND EXISTS (SELECT 1 FROM outbox o WHERE topic='flow.dlq' AND o.key=r.id AND o.published_at IS NOT NULL)`),
  );
  const task = uuid(dead.id);
  assert.equal(dead.attempts, 3);
  assert.equal(dead.error, "http_503");
  assert.equal(await post("/api/dlq/" + task + "/replay", "{}", 202), run);
  const replay = await waitFor("DLQ replay", () =>
    sql(`
    SELECT (SELECT count(*) FROM effects WHERE run_id=r.id) AS effects,
      (SELECT count(*) FROM deliveries WHERE run_id=r.id) AS deliveries
    FROM runs r WHERE r.id='${run}' AND status='completed'
      AND NOT EXISTS (SELECT 1 FROM dlq WHERE task_id='${task}')`),
  );
  assert.deepEqual(replay, { effects: 1, deliveries: 4 });
  return true;
}

const health = await fetch(endpoint + "/healthz", {
  signal: AbortSignal.timeout(5000),
  redirect: "error",
});
const { ok, fixture } = await health.json();
assert.ok(ok && fixture === true, "Requires healthy ENABLE_FIXTURES=true API");
const workflowId = await workflow("/sink/deliver");
assert.ok(
  sql(`SELECT 1 AS ok FROM workflows WHERE id='${workflowId}'`),
  "API and selected Compose stack differ",
);
const start = performance.now();
// Start all requests before awaiting any. Only the first eight request the post-commit pause.
const submissions = Promise.all(
  Array.from({ length: size }, (_, index) =>
    trigger(workflowId, index < 8 ? { index, delayMs: 5000 } : { index }),
  ),
);
const [ids, killed] = await Promise.all([submissions, crash(workflowId)]);
assert.equal(new Set(ids).size, size);
const counts = await waitFor(
  "all workflow runs",
  () => {
    const row = sql(`SELECT count(*) AS submitted,
      count(*) FILTER(WHERE status='completed') AS completed,
      count(*) FILTER(WHERE status='failed') AS failed
    FROM runs WHERE workflow_id='${workflowId}'`);
    assert.equal(row.failed, 0);
    return row.completed === size ? row : null;
  },
  180000,
);
const elapsedMs = performance.now() - start;
assert.equal(counts.submitted, size);

// Group by business identity, independent of the idempotency keys chosen by the worker.
const audit = sql(`
  WITH ledger AS (
    SELECT r.id,count(e.effect_key) AS n FROM runs r LEFT JOIN effects e ON e.run_id=r.id
    WHERE r.workflow_id='${workflowId}' GROUP BY r.id
  ) SELECT array_agg(id) AS ids,sum(n) AS total_effects,
      count(*) FILTER (WHERE n=0) AS missing_effects,
      sum(greatest(n-1,0)) AS duplicate_side_effects FROM ledger`);
assert.deepEqual(new Set(audit.ids), new Set(ids));
delete audit.ids;
assert.deepEqual(audit, {
  total_effects: size,
  missing_effects: 0,
  duplicate_side_effects: 0,
});
const latency = sql(`
  SELECT count(first_claimed_at) AS claimed_tasks,
    round((percentile_disc(0.99) WITHIN GROUP (
      ORDER BY extract(epoch FROM (t.first_claimed_at-t.created_at))*1000))::numeric,3) AS dispatch_p99_ms
  FROM tasks t JOIN runs r ON r.id=t.run_id WHERE r.workflow_id='${workflowId}'`);
assert.equal(latency.claimed_tasks, size * 2);
assert.ok(
  Number.isFinite(latency.dispatch_p99_ms) && latency.dispatch_p99_ms >= 0,
);
const evidence = {
  ...counts,
  ...audit,
  ...latency,
  elapsed_ms: Math.round(elapsedMs),
  completed_workflows_per_second: Number(
    ((1000 * size) / elapsedMs).toFixed(2),
  ),
  victim: killed,
  dlq_replay_succeeded: await verifyReplay(),
};
const json = JSON.stringify(evidence, null, 2) + "\n";
await mkdir("reports/local", { recursive: true });
await writeFile("reports/local/chaos.json", json);
process.stdout.write(json);
