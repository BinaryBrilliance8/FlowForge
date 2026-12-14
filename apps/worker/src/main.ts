import { createServer } from "node:http";
import { Kafka, logLevel } from "kafkajs";
import { Pool } from "pg";
import { createClient } from "redis";
import { pino } from "pino";
import { settings } from "./policy.js";
import { Repository } from "./repository.js";
import { Runner } from "./runner.js";
import { registry, lag } from "./metrics.js";

const log = pino({ name: "worker" });
const parsed = settings.safeParse(process.env);
if (!parsed.success) {
  log.fatal(
    { fields: parsed.error.issues.map((x) => x.path.join(".")) },
    "invalid worker configuration",
  );
  process.exit(1);
}
const cfg = parsed.data;
const db = new Pool({
  connectionString: cfg.DATABASE_URL,
  max: cfg.WORKER_CONCURRENCY + 2,
  connectionTimeoutMillis: 3000,
  statement_timeout: 5000,
  idle_in_transaction_session_timeout: 10000,
});
db.on("error", () => log.warn("idle Postgres connection lost"));
const redis = createClient({
  url: cfg.REDIS_URL,
  disableOfflineQueue: true,
  commandsQueueMaxLength: 2048,
});
redis.on("error", () => log.warn("Redis unavailable"));
const repository = new Repository(db, cfg.LEASE_MS, cfg.MAX_ATTEMPTS);
const runner = new Runner(cfg, repository, log, (data) =>
  redis.publish("flow.events", data),
);
const kafka = new Kafka({
  clientId: "flow-worker",
  brokers: cfg.KAFKA_BROKERS,
  logLevel: logLevel.NOTHING,
});
const consumer = kafka.consumer({
  groupId: "flow-workers",
  sessionTimeout: 12000,
  heartbeatInterval: 2000,
  rebalanceTimeout: 30000,
  allowAutoTopicCreation: false,
});
let joined = false,
  draining = false;
consumer.on(consumer.events.GROUP_JOIN, () => {
  joined = true;
  log.info("consumer group joined");
});
consumer.on(consumer.events.REBALANCING, () => {
  joined = false;
  lag.reset();
});
consumer.on(consumer.events.CRASH, ({ payload }) => {
  joined = false;
  log.error(
    { restarting: payload.restart, kind: payload.error.name },
    "consumer stopped",
  );
  if (!payload.restart) void shutdown(1);
});

const server = createServer(async (req, res) => {
  try {
    if (req.url === "/metrics") {
      res.setHeader("content-type", registry.contentType);
      res.end(await registry.metrics());
      return;
    }
    if (req.url === "/livez") {
      res.end("ok");
      return;
    }
    if (req.url !== "/healthz") {
      res.writeHead(404).end();
      return;
    }
    const ready = joined && !draining && redis.isReady;
    if (ready) await db.query("SELECT 1");
    res
      .writeHead(ready ? 200 : 503, { "content-type": "application/json" })
      .end(JSON.stringify({ ok: ready }));
  } catch {
    res.writeHead(503).end();
  }
});

async function shutdown(code: number) {
  if (draining) return;
  draining = true;
  log.info("draining active tasks");
  setTimeout(() => process.exit(1), 28000).unref();
  try {
    await consumer.stop();
    await consumer.disconnect();
    if (redis.isOpen) await redis.close();
    await db.end();
  } catch {
    log.error("drain failed, outstanding leases will expire");
    code = 1;
  }
  server.close(() => process.exit(code));
}
for (const name of ["SIGTERM", "SIGINT"])
  process.once(name, () => {
    void shutdown(0);
  });

async function start() {
  server.listen(cfg.WORKER_PORT, "0.0.0.0");
  await Promise.all([
    db.query("SELECT 1"),
    redis.connect(),
    consumer.connect(),
  ]);
  await consumer.subscribe({ topic: "flow.tasks", fromBeginning: true });
  await consumer.run({
    eachBatchAutoResolve: false,
    autoCommitInterval: 1000,
    partitionsConsumedConcurrently: cfg.WORKER_CONCURRENCY,
    async eachBatch({
      batch,
      heartbeat,
      isRunning,
      isStale,
      resolveOffset,
      commitOffsetsIfNecessary,
    }) {
      for (const message of batch.messages) {
        if (draining || !isRunning() || isStale()) break;
        await runner.consume(
          message.value,
          batch.partition,
          message.offset,
          heartbeat,
        );
        resolveOffset(message.offset);
        lag.set(
          { partition: String(batch.partition) },
          Math.max(
            0,
            Number(BigInt(batch.highWatermark) - BigInt(message.offset) - 1n),
          ),
        );
        await commitOffsetsIfNecessary();
        await heartbeat();
      }
    },
  });
}
start().catch((e) => {
  log.fatal(
    {
      kind: e instanceof Error ? e.name : "unknown",
      message: e instanceof Error ? e.message.slice(0, 160) : "unknown",
    },
    "worker startup failed",
  );
  void shutdown(1);
});
