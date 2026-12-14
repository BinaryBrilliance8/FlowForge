import { PrismaClient, type Prisma } from "@prisma/client";
import { PrismaPg } from "@prisma/adapter-pg";
import { createHash, randomUUID } from "node:crypto";
import { Fault, workflow } from "./domain.js";

const runFields = {
  id: true,
  workflowId: true,
  status: true,
  payload: true,
  createdAt: true,
  updatedAt: true,
};
export class Store {
  readonly db: PrismaClient;
  constructor(url: string) {
    this.db = new PrismaClient({
      adapter: new PrismaPg({
        connectionString: url,
        max: 20,
        connectionTimeoutMillis: 10000,
        statement_timeout: 15000,
      }),
    });
  }
  async state() {
    const orderBy = { createdAt: "desc" } as const;
    const [workflows, runs, dlq, alerts] = await Promise.all([
      this.db.workflow.findMany({
        orderBy,
        take: 100,
        select: { name: true, id: true, steps: true },
      }),
      this.db.run.findMany({ orderBy, take: 100, select: runFields }),
      this.db
        .$queryRaw`SELECT task_id AS "taskId",run_id AS "runId",step_id AS "stepId",d.error,d.created_at AS "createdAt" FROM dlq d JOIN tasks t ON t.id=d.task_id ORDER BY d.created_at DESC LIMIT 100`,
      this.db.alert.findMany({
        orderBy,
        take: 100,
        select: {
          runId: true,
          stepId: true,
          score: true,
          detail: true,
          createdAt: true,
        },
      }),
    ]);
    return { workflows, runs, dlq, alerts };
  }
  async inspect(id: string) {
    const run = await this.db.run.findUnique({
      where: { id },
      select: runFields,
    });
    if (!run) throw new Fault(404, "Unknown run");
    const tasks = await this.db.task.findMany({
      where: { runId: id },
      orderBy: { createdAt: "asc" },
      select: {
        id: true,
        stepId: true,
        status: true,
        attempts: true,
        input: true,
        output: true,
        error: true,
        createdAt: true,
        updatedAt: true,
      },
    });
    return { ...run, tasks };
  }
  async trigger(
    workflowId: string,
    key: string,
    input: Prisma.InputJsonObject,
    wire: Buffer,
  ) {
    const spec = await this.db.workflow.findUnique({
      where: { id: workflowId },
      select: { name: true, steps: true },
    });
    if (!spec) throw new Fault(404, "Unknown workflow");
    const first = workflow.parse(spec).steps[0].id;
    const hash = createHash("sha256").update(wire).digest("hex");
    const id = randomUUID(),
      task = randomUUID();
    return this.db.$transaction(
      async (tx) => {
        // A concurrent insert on the same key blocks here until its winner commits.
        const inserted =
          await tx.$executeRaw`INSERT INTO runs(id,workflow_id,payload,idempotency_key,payload_hash)
    VALUES (${id},${workflowId},${JSON.stringify(input)}::jsonb,${key},${hash}) ON CONFLICT(workflow_id,idempotency_key) DO NOTHING`;
        if (!inserted) {
          const prior = await tx.run.findUniqueOrThrow({
            where: {
              workflowId_idempotencyKey: { workflowId, idempotencyKey: key },
            },
          });
          if (prior.payloadHash !== hash)
            throw new Fault(
              409,
              "Idempotency key already used for different bytes",
            );
          return prior.id;
        }
        await tx.task.create({
          data: { id: task, runId: id, stepId: first, input },
        });
        await this.enqueue(tx, id, task);
        return id;
      },
      { maxWait: 30000, timeout: 15000 },
    );
  }
  private async enqueue(
    tx: Prisma.TransactionClient,
    run: string,
    task: string,
  ) {
    await tx.$executeRaw`INSERT INTO outbox(topic,key,payload) VALUES ('flow.tasks',${run},${JSON.stringify({ taskId: task })}::jsonb)`;
  }
  async replay(task: string) {
    return this.db.$transaction(async (tx) => {
      const [row] = await tx.$queryRaw<
        { run_id: string }[]
      >`UPDATE tasks SET status='pending',attempts=0,error=NULL,
    available_at=now(),updated_at=now() WHERE id=${task} AND status='failed'
    AND EXISTS(SELECT 1 FROM dlq WHERE task_id=${task}) RETURNING run_id`;
      if (!row) throw new Fault(409, "Task is not dead-lettered");
      await tx.$executeRaw`DELETE FROM dlq WHERE task_id=${task}`;
      await tx.run.update({
        where: { id: row.run_id },
        data: { status: "running", updatedAt: new Date() },
      });
      await this.enqueue(tx, row.run_id, task);
      return row.run_id;
    });
  }
  async receive(key: string, run: string, step: string, flaky: boolean) {
    return this.db.$transaction(async (tx) => {
      const [task] = await tx.$queryRaw<
        { id: string }[]
      >`SELECT id FROM tasks WHERE id=${key} AND run_id=${run} AND step_id=${step} FOR UPDATE`;
      if (!task) throw new Fault(400, "Invalid local delivery");
      await tx.$executeRaw`INSERT INTO deliveries(effect_key,run_id,step_id) VALUES (${key},${run},${step})`;
      if (flaky) {
        const [r] = await tx.$queryRaw<
          { n: number }[]
        >`SELECT count(*)::int AS n FROM deliveries WHERE effect_key=${key}`;
        if (r.n <= 3) return "refuse";
      }
      const n =
        await tx.$executeRaw`INSERT INTO effects(effect_key,run_id,step_id) VALUES (${key},${run},${step}) ON CONFLICT DO NOTHING`;
      return n ? "applied" : "duplicate";
    });
  }
}
