import express, {
  type NextFunction,
  type Request,
  type Response,
} from "express";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { WebSocketServer } from "ws";
import { z } from "zod";
import { pino } from "pino";
import { register, collectDefaultMetrics } from "prom-client";
import { createClient } from "redis";
import {
  Fault,
  equal,
  authentic,
  workflow,
  payload,
  keySchema,
} from "./domain.js";
import { Store } from "./repository.js";
import { relay } from "./relay.js";

const cfg = z
  .object({
    DATABASE_URL: z.url(),
    REDIS_URL: z.url(),
    KAFKA_BROKERS: z.string().min(1),
    ADMIN_TOKEN: z.string().min(24),
    WEBHOOK_SECRET: z.string().min(24),
    WEB_ORIGIN: z.url().default("http://127.0.0.1:3090"),
    ENABLE_FIXTURES: z.enum(["true", "false"]).default("false"),
  })
  .parse(process.env);
const log = pino({ name: "api" }),
  store = new Store(cfg.DATABASE_URL);
const bus = createClient({ url: cfg.REDIS_URL });
bus.on("error", () => log.warn("redis disconnected"));
await bus.connect();
const dispatch = await relay(
  cfg.DATABASE_URL,
  cfg.KAFKA_BROKERS.split(","),
  log,
);
const app = express(),
  server = createServer(app);
app.disable("x-powered-by");
collectDefaultMetrics();
app.get("/livez", (_req, res) => res.send("ok"));
app.get("/healthz", async (_req, res) => {
  await store.db.$queryRaw`SELECT 1`;
  const ok = dispatch.healthy() && bus.isReady;
  res
    .status(ok ? 200 : 503)
    .json({ ok, fixture: cfg.ENABLE_FIXTURES === "true" });
});
app.get("/metrics", async (_req, res) =>
  res.type(register.contentType).send(await register.metrics()),
);
app.use("/api", (req, res, next) => {
  const origin = req.get("origin");
  if (origin && origin !== cfg.WEB_ORIGIN)
    throw new Fault(403, "Invalid origin");
  res.set({
    "Cache-Control": "no-store",
    "Access-Control-Allow-Origin": cfg.WEB_ORIGIN,
    "Access-Control-Allow-Headers":
      "Content-Type, Authorization, Idempotency-Key",
    "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
  });
  if (req.method === "OPTIONS") {
    res.sendStatus(204);
    return;
  }
  if (!equal(req.get("authorization") ?? "", "Bearer " + cfg.ADMIN_TOKEN))
    throw new Fault(401, "Authentication required");
  next();
});
const parseRaw = (buf: Buffer) => {
  try {
    return JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(buf),
    ) as unknown;
  } catch {
    throw new Fault(400, "Invalid JSON");
  }
};
app.post(
  "/hooks/:id",
  express.raw({ type: "application/json", limit: "32kb", inflate: false }),
  async (req, res) => {
    const id = z.uuid().parse(req.params.id),
      key = keySchema.parse(req.get("idempotency-key"));
    if (!Buffer.isBuffer(req.body)) throw new Fault(415, "Expected JSON");
    if (
      !authentic(
        cfg.WEBHOOK_SECRET,
        req.get("x-timestamp") ?? "",
        id,
        key,
        req.body,
        req.get("x-signature") ?? "",
      )
    )
      throw new Fault(401, "Signature rejected");
    res
      .status(202)
      .json({
        id: await store.trigger(
          id,
          key,
          payload.parse(parseRaw(req.body)),
          req.body,
        ),
      });
  },
);
app.use(express.json({ limit: "96kb", inflate: false }));
app.get("/api/state", async (_req, res) => res.json(await store.state()));
app.get("/api/runs/:id", async (req, res) =>
  res.json(await store.inspect(z.uuid().parse(req.params.id))),
);
app.post("/api/workflows", async (req, res) => {
  const data = workflow.parse(req.body);
  res
    .status(201)
    .json(
      await store.db.workflow.create({
        data: { id: randomUUID(), ...data },
        select: { id: true, name: true, steps: true },
      }),
    );
});
app.post("/api/workflows/:id/run", async (req, res) => {
  const key = keySchema.parse(req.get("idempotency-key") ?? randomUUID());
  const input = payload.parse(req.body);
  res
    .status(202)
    .json({
      id: await store.trigger(
        z.uuid().parse(req.params.id),
        key,
        input,
        Buffer.from(JSON.stringify(input)),
      ),
    });
});
app.post("/api/dlq/:taskId/replay", async (req, res) =>
  res
    .status(202)
    .json({ id: await store.replay(z.uuid().parse(req.params.taskId)) }),
);
// The demo receiver commits its effect BEFORE waiting. A retried HTTP delivery must be observable.
if (cfg.ENABLE_FIXTURES === "true") {
  app.post("/sink/:mode", async (req, res) => {
    const mode = z.enum(["deliver", "review", "flaky"]).parse(req.params.mode);
    const key = z.uuid().parse(req.get("idempotency-key"));
    const { runId, stepId, input } = z
      .object({ runId: z.uuid(), stepId: z.string(), input: z.json() })
      .parse(req.body);
    const result = await store.receive(key, runId, stepId, mode === "flaky");
    if (result === "refuse") throw new Fault(503, "Transient receiver failure");
    const delay = z
      .object({ delayMs: z.int().min(0).max(9500) })
      .safeParse(input);
    if (result === "applied" && delay.success) await sleep(delay.data.delayMs);
    res.json({ accepted: true, receipt: key, mode });
  });
}
app.use((_req, _res, next) => next(new Fault(404, "No route")));
app.use((e: unknown, _req: Request, res: Response, _next: NextFunction) => {
  if (e instanceof Fault) {
    res.status(e.status).json({ error: e.message });
    return;
  }
  if (e instanceof z.ZodError || e instanceof SyntaxError) {
    res.status(400).json({ error: "Invalid input" });
    return;
  }
  if (z.object({ status: z.literal(413) }).safeParse(e).success) {
    res.status(413).json({ error: "Payload too large" });
    return;
  }
  log.error(
    {
      kind: e instanceof Error ? e.name : "unknown",
      code: z.object({ code: z.string() }).safeParse(e).data?.code,
    },
    "request failed",
  );
  res.status(503).json({ error: "Service temporarily unavailable" });
});
const wss = new WebSocketServer({
  server,
  path: "/ws",
  maxPayload: 2048,
  perMessageDeflate: false,
});
const live = new Set<import("ws").WebSocket>();
wss.on("connection", (ws, req) => {
  if (req.headers.origin && req.headers.origin !== cfg.WEB_ORIGIN) {
    ws.close(1008);
    return;
  }
  ws.on("error", () => ws.terminate());
  const timer = setTimeout(() => ws.terminate(), 5000);
  ws.once("message", (buf) => {
    clearTimeout(timer);
    try {
      const { token } = z
        .strictObject({ token: z.string() })
        .parse(JSON.parse(buf.toString()));
      if (!equal(token, cfg.ADMIN_TOKEN)) {
        ws.close(1008);
        return;
      }
      live.add(ws);
      ws.send('{"type":"ready"}');
    } catch {
      ws.close(1008);
    }
  });
  ws.on("close", () => {
    clearTimeout(timer);
    live.delete(ws);
  });
});
await bus.subscribe("flow.events", (msg) => {
  for (const ws of live) {
    if (ws.bufferedAmount > 131072) {
      ws.terminate();
      continue;
    }
    if (ws.readyState === ws.OPEN) ws.send(msg);
  }
});
server.listen(8080, "0.0.0.0", () => log.info("listening"));
async function shutdown() {
  for (const ws of wss.clients) ws.terminate();
  await new Promise<void>((resolve) => server.close(() => resolve()));
  await dispatch.close();
  bus.destroy();
  await store.db.$disconnect();
}
process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
