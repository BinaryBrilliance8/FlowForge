import { strict as assert } from "node:assert";
import { test } from "node:test";
import {
  settings,
  stepSchema,
  notification,
  retryDelay,
  decision,
} from "../src/policy.js";
import { execute } from "../src/actions.js";

const env = {
  DATABASE_URL: "postgresql://postgres@localhost/test",
  KAFKA_BROKERS: "kafka:9092",
  REDIS_URL: "redis://redis:6379",
  ACTION_ORIGIN: "http://api:8080",
};
const config = settings.parse(env);
const task = { id: "immutable-id", runId: "run", input: { approved: false } };
const signal = new AbortController().signal;
const action = {
  id: "ship",
  type: "http_action",
  path: "/sink/deliver",
  timeoutMs: 500,
};
const ai = {
  id: "decide",
  type: "ai_agent_step",
  prompt: "Return a decision",
  next: "ship",
  onFalse: "review",
} as const;

test("worker rejects invalid broker and unsafe operator configuration", () => {
  assert.equal(
    settings.safeParse({ ...env, MOCK_LLM: "false" }).success,
    false,
  );
  for (const ACTION_ORIGIN of [
    "file:///root",
    "http://user:pass@example.org",
    "https://example.org/private",
  ]) {
    assert.equal(settings.safeParse({ ...env, ACTION_ORIGIN }).success, false);
  }
  assert.equal(settings.safeParse({ ...env, LEASE_MS: -1 }).success, false);
  assert.equal(
    notification.safeParse({ taskId: { id: "nested" } }).success,
    false,
  );
  assert.equal(notification.safeParse({ taskId: "bad\0id" }).success, false);
  assert.equal(
    notification.safeParse({ taskId: "440d5d4f-83a0-400b-8b6b-ab1d171a8128" })
      .success,
    true,
  );
});

test("tasks cannot override the configured origin or smuggle path segments", () => {
  assert.ok(stepSchema.safeParse(action).success);
  for (const path of [
    "//example.org",
    "http://example.org",
    "/foo/../admin",
    "/foo?url=http://example.org",
    "/%2e%2e",
    "/a\\b",
  ]) {
    assert.equal(stepSchema.safeParse({ ...action, path }).success, false);
  }
});

test("equal jitter has a strictly positive lower bound and a 30s ceiling", () => {
  assert.equal(retryDelay(1, 0), 125);
  assert.equal(retryDelay(2, 0), 250);
  assert.equal(retryDelay(3, 0.5), 750);
  assert.equal(retryDelay(20, 1), 30000);
});

test("verified hook forwards input unchanged, only a validated boolean selects the branch", async () => {
  assert.deepEqual(
    await execute(
      config,
      task,
      { id: "start", type: "webhook_trigger", next: "decide" },
      signal,
    ),
    { ok: true, output: task.input, next: "decide" },
  );
  for (const approved of [false, true]) {
    const result = await execute(
      config,
      { ...task, input: { approved } },
      ai,
      signal,
    );
    assert.ok(result.ok);
    assert.equal(result.next, approved ? "ship" : "review");
    assert.equal(decision.parse(result.output).approved, approved);
  }
  for (const result of [
    { approved: "false", summary: "oops" },
    { approved: false },
    { approved: true, summary: "ok", next: "admin" },
  ]) {
    assert.equal(decision.safeParse(result).success, false);
  }
});

test("lease loss cancels a task before the request starts", async () => {
  const result = await execute(
    config,
    task,
    stepSchema.parse(action),
    AbortSignal.abort(),
  );
  assert.deepEqual(result, { ok: false, reason: "lease_lost" });
});

test("HTTP contract reuses the task id across retries and refuses redirect or malformed JSONB", async (t) => {
  const seen: string[] = [];
  const responses = [
    new Response(null, {
      status: 307,
      headers: { Location: "https://example.org" },
    }),
    Response.json({ receipt: "\0" }),
    new Response("x".repeat(65537)),
    Response.json({ accepted: true }),
  ];
  t.mock.method(globalThis, "fetch", async (url: URL, init: RequestInit) => {
    assert.equal(url.href, "http://api:8080/sink/deliver");
    assert.equal(init.redirect, "manual");
    const headers = new Headers(init.headers);
    assert.equal(headers.has("authorization"), false);
    seen.push(headers.get("idempotency-key")!);
    return responses.shift();
  });
  const send = () => execute(config, task, stepSchema.parse(action), signal);
  for (const reason of ["http_307", "invalid_response", "oversized_response"]) {
    assert.deepEqual(await send(), { ok: false, reason });
  }
  assert.deepEqual(await send(), {
    ok: true,
    output: { accepted: true },
    next: undefined,
  });
  assert.deepEqual(seen, Array(4).fill(task.id));
});

test("live adapter enforces the decision schema before branching", async (t) => {
  const live = settings.parse({
    ...env,
    MOCK_LLM: "false",
    LLM_KEY: "test-only",
    LLM_URL: "https://model.example/v1/chat/completions",
  });
  const replies = [
    { approved: "false", summary: "no" },
    { approved: false, summary: "review" },
  ];
  t.mock.method(globalThis, "fetch", async (url: URL, init: RequestInit) => {
    assert.equal(url.href, live.LLM_URL);
    assert.equal(
      new Headers(init.headers).get("authorization"),
      "Bearer test-only",
    );
    assert.equal(JSON.parse(String(init.body)).stream, false);
    return Response.json({
      choices: [{ message: { content: JSON.stringify(replies.shift()) } }],
    });
  });
  assert.deepEqual(await execute(live, task, ai, signal), {
    ok: false,
    reason: "invalid_response",
  });
  assert.deepEqual(await execute(live, task, ai, signal), {
    ok: true,
    next: "review",
    output: { approved: false, summary: "review" },
  });
});

test("Compose passes an empty optional model URL in demo mode", () => {
  assert.equal(settings.safeParse({ ...env, MOCK_LLM: "true", LLM_URL: "" }).success, true);
  assert.equal(settings.safeParse({ ...env, LLM_URL: "invalid" }).success, false);
  assert.equal(settings.safeParse({ ...env, ACTION_ORIGIN: "" }).success, false);
});
