import { Kafka, logLevel } from "kafkajs";
import { Pool } from "pg";
import { setTimeout as sleep } from "node:timers/promises";
import { Gauge, Counter } from "prom-client";
import type { Logger } from "pino";
const pending = new Gauge({
  name: "flow_outbox_pending",
  help: "Unpublished outbox rows",
});
const depth = new Gauge({
  name: "flow_dlq_depth",
  help: "Steps awaiting manual replay",
});
const recovered = new Counter({
  name: "flow_lease_recoveries_total",
  help: "Requeued expired leases",
});
type EventRow = { id: string; key: string; topic: string; payload: unknown };

export async function relay(url: string, brokers: string[], log: Logger) {
  const kafka = new Kafka({
    clientId: "flow-relay",
    brokers,
    logLevel: logLevel.ERROR,
    retry: { retries: 6 },
  });
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    waitForLeaders: true,
    topics: ["flow.tasks", "flow.telemetry", "flow.dlq"].map((topic) => ({
      topic,
      numPartitions: topic === "flow.tasks" ? 16 : 1,
      replicationFactor: 1,
    })),
  });
  await admin.disconnect();
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  const db = new Pool({
    connectionString: url,
    max: 3,
    connectionTimeoutMillis: 4000,
    statement_timeout: 8000,
  });
  let stopping = false,
    lastOk = Date.now();
  async function batch() {
    const conn = await db.connect();
    try {
      await conn.query("BEGIN");
      const { rows } =
        await conn.query<EventRow>(`SELECT id,key,topic,payload FROM outbox
    WHERE published_at IS NULL AND available_at<=now()
    ORDER BY available_at,id LIMIT 256 FOR UPDATE SKIP LOCKED`);
      if (rows.length) {
        const groups = [...new Set(rows.map((r) => r.topic))];
        await producer.sendBatch({
          acks: -1,
          topicMessages: groups.map((topic) => ({
            topic,
            messages: rows
              .filter((r) => r.topic === topic)
              .map((r) => ({ key: r.key, value: JSON.stringify(r.payload) })),
          })),
        });
        // Lost acknowledgement or DB rollback can duplicate messages. Never mark before Kafka ack.
        await conn.query(
          "UPDATE outbox SET published_at=now() WHERE id=ANY($1::bigint[])",
          [rows.map((r) => r.id)],
        );
      }
      await conn.query("COMMIT");
      lastOk = Date.now();
      return rows.length;
    } catch (error) {
      await conn.query("ROLLBACK");
      throw error;
    } finally {
      conn.release();
    }
  }
  async function recover() {
    const r = await db.query(`WITH expired AS (
     SELECT id FROM tasks WHERE status='running' AND lease_until<now() ORDER BY lease_until LIMIT 128 FOR UPDATE SKIP LOCKED
   ), ready AS (
     UPDATE tasks t SET status='pending',lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now()
     FROM expired e WHERE t.id=e.id RETURNING t.run_id,t.id
   ) INSERT INTO outbox(topic,key,payload) SELECT 'flow.tasks',run_id,jsonb_build_object('taskId',id) FROM ready`);
    recovered.inc(r.rowCount ?? 0);
    const [row] = (
      await db.query<{ pending: number; depth: number }>(
        "SELECT (SELECT count(*)::int FROM outbox WHERE published_at IS NULL) pending,(SELECT count(*)::int FROM dlq) depth",
      )
    ).rows;
    pending.set(row.pending);
    depth.set(row.depth);
  }
  async function loop(kind: "relay" | "recover") {
    while (!stopping) {
      try {
        if (kind === "recover") {
          await recover();
          await sleep(500);
        } else if (!(await batch())) await sleep(15);
      } catch (error) {
        log.error(
          { kind, errType: error instanceof Error ? error.name : "dependency" },
          "retrying background work",
        );
        await sleep(500);
      }
    }
  }
  const loops = Promise.all([loop("relay"), loop("recover")]);
  return {
    healthy: () => Date.now() - lastOk < 30000,
    close: async () => {
      stopping = true;
      await loops;
      await producer.disconnect();
      await db.end();
    },
  };
}
