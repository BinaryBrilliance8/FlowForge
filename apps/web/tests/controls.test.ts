import assert from "node:assert/strict";
import test from "node:test";
import {
  append,
  edit,
  initial,
  parsePayload,
  remove,
  validate,
} from "../lib/model";
import { runDetail, snapshot } from "../lib/api";

const valid = (steps: typeof initial.steps) =>
  validate.safeParse({ name: "Routing", steps }).success;
test("renaming a selected branch rewires its decision and leaves the saved graph unchanged", () => {
  const renamed = edit(initial.steps, 3, {
    ...initial.steps[3]!,
    id: "manual",
  });
  const decision = renamed[1];
  assert.ok(decision?.type === "ai_agent_step");
  assert.equal(decision.onFalse, "manual");
  assert.equal(initial.steps[3]?.id, "review");
  assert.ok(valid(renamed));
});
test("removing the final action clears the incoming route; appending a follow-up keeps the graph reachable", () => {
  const omitted = remove(initial.steps, 3);
  assert.ok(valid(omitted));
  const added = append(omitted, "http_action");
  assert.equal(added[2]?.next, added[3]?.id);
  assert.ok(valid(added));
});
test("cycles, duplicate IDs, invalid webhooks and orphan actions cannot be saved", () => {
  assert.ok(
    !valid(
      edit(initial.steps, 1, {
        id: "decision",
        type: "ai_agent_step",
        prompt: "test",
        next: "incoming",
        onFalse: "review",
      }),
    ),
  );
  assert.ok(
    !valid(edit(initial.steps, 3, { ...initial.steps[3]!, id: "deliver" })),
  );
  assert.ok(
    !valid(
      edit(initial.steps, 1, {
        type: "webhook_trigger",
        id: "decision",
        next: "deliver",
      }),
    ),
  );
  assert.ok(
    !valid(
      edit(initial.steps, 0, {
        type: "webhook_trigger",
        id: "incoming",
        next: "review",
      }),
    ),
  );
});
test("allow custom receiver paths but reject full URLs and traversal", () => {
  const ok = (path: string) =>
    valid(
      edit(initial.steps, 2, {
        id: "deliver",
        type: "http_action",
        path,
        timeoutMs: 500,
      }),
    );
  assert.ok(ok("/hooks/inbox/a_1"));
  for (const path of [
    "//other",
    "http://example.org",
    "/../private",
    "/bad?x=1",
  ])
    assert.ok(!ok(path));
});
test("run payloads require a JSON object", () => {
  assert.deepEqual(parsePayload('{"approved":false}'), { approved: false });
  for (const raw of ["null", "12", "[]", "bad"])
    assert.throws(() => parsePayload(raw), /JSON object/);
});
test("server timestamps and retry attempts are validated before rendering", () => {
  const iso = "2026-01-01T12:00:00.000Z";
  const run = {
    id: "r",
    workflowId: "a",
    status: "running",
    payload: {},
    createdAt: iso,
    updatedAt: iso,
  };
  const task = {
    id: "t",
    stepId: "incoming",
    status: "pending",
    attempts: 1,
    input: {},
    output: null,
    error: null,
    createdAt: iso,
    updatedAt: iso,
  };
  assert.ok(runDetail.safeParse({ ...run, tasks: [task] }).success);
  assert.ok(
    !runDetail.safeParse({ ...run, tasks: [{ ...task, attempts: "1" }] })
      .success,
  );
  assert.ok(
    snapshot.safeParse({
      workflows: [{ id: "a", ...initial }],
      runs: [run],
      alerts: [],
      dlq: [],
    }).success,
  );
  assert.ok(
    !snapshot.safeParse({
      workflows: [],
      runs: [{ ...run, createdAt: "now" }],
      alerts: [],
      dlq: [],
    }).success,
  );
});
