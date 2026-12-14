import test from "node:test";
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { authentic, workflow } from "../src/domain.js";
const trigger = { id: "start", type: "webhook_trigger", next: "send" };
const send = {
  id: "send",
  type: "http_action",
  path: "/sink/deliver",
  timeoutMs: 500,
};
const valid = (...steps: unknown[]) =>
  workflow.safeParse({ name: "Workflow", steps }).success;
test("accepts a branching DAG and rejects dormant nodes, duplicate IDs and cycles", () => {
  assert.ok(valid(trigger, send));
  assert.ok(
    valid(
      { ...trigger, next: "decide" },
      {
        id: "decide",
        type: "ai_agent_step",
        prompt: "Assess",
        next: "send",
        onFalse: "review",
      },
      send,
      { ...send, id: "review" },
    ),
  );
  for (const invalid of [
    [send, trigger],
    [trigger, send, send],
    [trigger, { ...send, next: "start" }],
    [trigger, send, { ...send, id: "lost" }],
    [trigger, { ...send, path: "//example.org" }],
    [trigger, { ...send, path: "/../../admin" }],
  ])
    assert.equal(valid(...invalid), false);
});
test("rejects timestamp replay, body edits, route and key substitution", () => {
  const ts = "1760000000",
    now = Number(ts) * 1000,
    raw = Buffer.from('{"a": 2}');
  const sig = createHmac("sha256", "secret")
    .update(ts + ".route.key.")
    .update(raw)
    .digest("hex");
  const check = (id = "route", k = "key", b = raw, t = now) =>
    authentic("secret", ts, id, k, b, sig, t);
  assert.ok(check());
  assert.ok(
    !check("other") &&
      !check("route", "other") &&
      !check("route", "key", Buffer.from('{"a":2}')) &&
      !check("route", "key", raw, now + 301000),
  );
});
