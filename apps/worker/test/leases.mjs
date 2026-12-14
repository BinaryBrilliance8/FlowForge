// Run after npm run build, against a disposable local PostgreSQL instance.
// Each run creates its own schema and uses an isolated search path.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Pool } from "pg";
import { Repository } from "../dist/repository.js";

export async function exercise(db) {
  const repo = new Repository(db, 6000, 3);
  const steps = [
    { id: "start", type: "webhook_trigger", next: "send" },
    { id: "send", type: "http_action", path: "/sink/deliver", timeoutMs: 5000 },
  ];
  await db.query(
    "INSERT INTO workflows (id,name,steps) VALUES ('workflow','test',$1)",
    [JSON.stringify(steps)],
  );
  await db.query(
    "INSERT INTO runs (id,workflow_id,payload,idempotency_key,payload_hash) VALUES ('run','workflow','{}','key','hash')",
  );
  await db.query(
    "INSERT INTO tasks (id,run_id,step_id,input) VALUES ('job','run','start','{}')",
  );
  const old = await repo.claim("job");
  assert.equal(old.step.type, "webhook_trigger");
  assert.equal(await repo.claim("job"), undefined);
  assert.equal(await repo.renew(old), true);
  await db.query("UPDATE tasks SET lease_until=now()-interval '1 second'");
  assert.equal(await repo.renew(old), false);
  const success = { ok: true, next: "send", output: { hello: "world" } };
  assert.equal(await repo.finish(old, success, 15), "stale");
  await db.query(
    "UPDATE tasks SET status='pending',lease_until=NULL,lease_token=NULL",
  );
  const replacement = await repo.claim("job");
  assert.notEqual(replacement.token, old.token);
  assert.equal(await repo.renew(old), false);
  assert.equal(await repo.finish(old, success, 15), "stale");
  assert.equal((await db.query("SELECT * FROM outbox")).rows.length, 0);
  // Force a duplicate child after the parent's UPDATE. The whole transaction must roll back.
  await assert.rejects(
    repo.finish(replacement, { ...success, next: "start" }, 80),
    { code: "23505" },
  );
  assert.equal(await repo.renew(replacement), true);
  assert.equal((await db.query("SELECT * FROM outbox")).rows.length, 0);
  assert.equal(await repo.finish(replacement, success, 100), "completed");
  assert.equal(await repo.finish(replacement, success, 110), "stale");
  assert.equal(await repo.claim("job"), undefined);
  const rows = (
    await db.query("SELECT payload FROM outbox WHERE topic='flow.tasks'")
  ).rows;
  assert.equal(rows.length, 1);
  const id = rows[0].payload.taskId;
  for (let attempt = 1; attempt <= 3; attempt++) {
    const claimed = await repo.claim(id);
    assert.equal(claimed.attempts, attempt);
    assert.deepEqual(claimed.input, success.output);
    const status = await repo.finish(
      claimed,
      { ok: false, reason: "http_503" },
      1,
    );
    assert.equal(status, attempt === 3 ? "failed" : "pending");
    if (attempt < 3) {
      const count = (
        await db.query(
          "SELECT 1 FROM tasks t JOIN outbox o ON t.id=o.payload->>'taskId' AND t.available_at=o.available_at WHERE t.id=$1",
          [id],
        )
      ).rows.length;
      assert.equal(count, 1);
      await db.query(
        "UPDATE tasks SET available_at=clock_timestamp() WHERE id=$1",
        [id],
      );
    }
  }
  assert.equal(
    (await db.query("SELECT status FROM runs")).rows[0].status,
    "failed",
  );
  assert.equal((await db.query("SELECT task_id FROM dlq")).rows[0].task_id, id);
  assert.equal(
    (await db.query("SELECT * FROM outbox WHERE topic='flow.dlq'")).rows.length,
    1,
  );
  const telemetry = (
    await db.query(
      "SELECT payload FROM outbox WHERE topic='flow.telemetry' ORDER BY id",
    )
  ).rows;
  assert.deepEqual(
    telemetry.map((row) => row.payload.retry_count),
    [1, 0, 1, 2],
  );
  assert.equal(new Set(telemetry.map((row) => row.payload.eventId)).size, 4);
  console.log(
    "PASS lease expiry, fencing, atomic child, bounded retries, DLQ and telemetry",
  );
}

export const ddl = await readFile(
  new URL(
    "../../api/prisma/migrations/001_init/migration.sql",
    import.meta.url,
  ),
  "utf8",
);
if (import.meta.main) {
  const connectionString = process.env.TEST_DATABASE_URL;
  assert.ok(
    connectionString &&
      ["postgres", "127.0.0.1", "localhost"].includes(
        new URL(connectionString).hostname,
      ),
    "requires TEST_DATABASE_URL on a disposable local PostgreSQL",
  );
  const schema = "ff_test_" + randomUUID().replaceAll("-", "");
  const db = new Pool({
    connectionString,
    max: 1,
    options: "-c search_path=" + schema,
  });
  try {
    await db.query("CREATE SCHEMA " + schema);
    assert.equal(
      (await db.query("SELECT current_schema() AS name")).rows[0].name,
      schema,
    );
    await db.query(ddl);
    await exercise(db);
  } finally {
    await db.query("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    await db.end();
  }
}
