import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { retryDelay, type Result } from "./policy.js";

export type Claim = {
  id: string;
  runId: string;
  stepId: string;
  workflowId: string;
  token: string;
  attempts: number;
  input: unknown;
  step: unknown;
  dispatch: number;
};
export type Outcome = "completed" | "pending" | "failed" | "stale";

export class Repository {
  constructor(
    readonly db: Pool,
    private leaseMs: number,
    private maxAttempts: number,
  ) {}

  // Kafka is a wake-up channel. Only a durable, due task can produce a lease.
  async claim(id: string): Promise<Claim | undefined> {
    const { rows } = await this.db.query<Claim>(
      `
      UPDATE tasks t SET status='running',attempts=t.attempts+1,lease_token=$2,
        first_claimed_at=COALESCE(t.first_claimed_at,clock_timestamp()),
        lease_until=clock_timestamp()+$3::int*interval '1 millisecond',updated_at=clock_timestamp()
      FROM runs r JOIN workflows w ON r.workflow_id=w.id
      WHERE t.id=$1 AND t.run_id=r.id AND r.status='running' AND t.status='pending'
        AND t.available_at<=clock_timestamp()
      RETURNING t.id, t.run_id AS "runId", t.step_id AS "stepId", r.workflow_id AS "workflowId",
        t.lease_token AS token,t.attempts,t.input,
        (SELECT item FROM jsonb_array_elements(w.steps) item WHERE item->>'id'=t.step_id LIMIT 1) AS step,
        extract(epoch FROM (clock_timestamp()-t.available_at))::float8 AS dispatch`,
      [id, randomUUID(), this.leaseMs],
    );
    return rows[0];
  }

  async renew(task: Claim) {
    const result = await this.db.query(
      `
      UPDATE tasks SET lease_until=clock_timestamp()+$3::int*interval '1 millisecond', updated_at=clock_timestamp()
      WHERE id=$1 AND lease_token=$2 AND status='running' AND lease_until>clock_timestamp()`,
      [task.id, task.token, this.leaseMs],
    );
    return result.rowCount === 1;
  }

  // A malformed broker record cannot refer to a valid task. Preserve only its coordinates.
  async quarantine(partition: number, offset: string) {
    const taskId = "flow.tasks-" + partition + "-" + offset;
    await this.db.query(
      "INSERT INTO outbox(topic,key,payload) VALUES ('flow.dlq',$1,$2::jsonb)",
      [taskId, JSON.stringify({ taskId, error: "invalid_notification" })],
    );
  }

  async finish(
    task: Claim,
    result: Result,
    durationMs: number,
  ): Promise<Outcome> {
    const status = result.ok
      ? "completed"
      : task.attempts >= this.maxAttempts
        ? "failed"
        : "pending";
    const delay = status === "pending" ? retryDelay(task.attempts) : 0;
    const client = await this.db.connect();
    try {
      await client.query("BEGIN");
      // A reaped or expired owner cannot write completion, children, DLQ, or telemetry.
      const updated = await client.query(
        `
        UPDATE tasks SET status=$3, output=$4::jsonb, error=$5, lease_token=NULL, lease_until=NULL,
          available_at=CASE WHEN $3='pending' THEN clock_timestamp()+$6::int*interval '1 millisecond' ELSE available_at END,
          updated_at=clock_timestamp()
        WHERE id=$1 AND lease_token=$2 AND status='running' AND lease_until>clock_timestamp()`,
        [
          task.id,
          task.token,
          status,
          result.ok ? JSON.stringify(result.output) : null,
          result.ok ? null : result.reason,
          delay,
        ],
      );
      if (updated.rowCount !== 1) {
        await client.query("ROLLBACK");
        return "stale";
      }
      let next: string | undefined;
      if (result.ok && result.next) {
        next = randomUUID();
        await client.query(
          `
          INSERT INTO tasks (id,run_id,step_id,input)
          VALUES ($1,$2,$3,$4::jsonb)`,
          [next, task.runId, result.next, JSON.stringify(result.output)],
        );
      } else if (!result.ok && status === "pending") {
        next = task.id;
      } else {
        await client.query(
          "UPDATE runs SET status=$2,updated_at=clock_timestamp() WHERE id=$1",
          [task.runId, status],
        );
        if (!result.ok) {
          await client.query(
            `
            INSERT INTO dlq (task_id,error) VALUES ($1,$2)
            ON CONFLICT(task_id) DO UPDATE SET error=excluded.error,created_at=clock_timestamp()`,
            [task.id, result.reason],
          );
          await client.query(
            "INSERT INTO outbox(topic,key,payload) VALUES ('flow.dlq',$1,$2::jsonb)",
            [
              task.runId,
              JSON.stringify({ taskId: task.id, error: result.reason }),
            ],
          );
        }
      }
      if (next) {
        // The message and task share the same database timestamp, even for delayed retries.
        await client.query(
          `
          INSERT INTO outbox(topic,key,payload,available_at)
          SELECT 'flow.tasks',run_id,jsonb_build_object('taskId',id),available_at FROM tasks WHERE id=$1`,
          [next],
        );
      }
      const telemetry = {
        eventId: randomUUID(),
        runId: task.runId,
        workflowId: task.workflowId,
        stepId: task.stepId,
        duration_ms: durationMs,
        status: result.ok ? "success" : "error",
        retry_count: task.attempts - 1,
      };
      await client.query(
        "INSERT INTO outbox(topic,key,payload) VALUES ('flow.telemetry',$1,$2::jsonb)",
        [task.runId, JSON.stringify(telemetry)],
      );
      await client.query("COMMIT");
      return status;
    } catch (e) {
      await client.query("ROLLBACK").catch(() => {});
      throw e;
    } finally {
      client.release();
    }
  }
}
