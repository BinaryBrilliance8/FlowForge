import type { Logger } from "pino";
import { execute } from "./actions.js";
import {
  notification,
  stepSchema,
  type Settings,
  type Result,
} from "./policy.js";
import type { Repository, Claim } from "./repository.js";
import * as m from "./metrics.js";

export class Runner {
  constructor(
    private cfg: Settings,
    private repo: Repository,
    private log: Logger,
    private publish: (data: string) => Promise<unknown>,
  ) {}

  private notify(task: Claim, status: string) {
    const event = {
      type: "task",
      runId: task.runId,
      stepId: task.stepId,
      status,
    };
    // Redis is an invalidation feed. A disconnected subscriber reloads PostgreSQL state.
    void this.publish(JSON.stringify(event)).catch(() =>
      this.log.warn({ taskId: task.id }, "broadcast failed"),
    );
  }

  async consume(
    value: Buffer | null,
    partition: number,
    offset: string,
    heartbeat: () => Promise<void>,
  ) {
    let body: unknown;
    try {
      body = JSON.parse(value?.toString("utf8") ?? "null");
    } catch {
      body = null;
    }
    const parsed = notification.safeParse(body);
    if (!parsed.success) {
      await this.repo.quarantine(partition, offset);
      m.malformed.inc();
      return;
    }
    const task = await this.repo.claim(parsed.data.taskId);
    if (!task) return; // Duplicate, cancelled, or another worker holds the lease.

    m.active.inc();
    m.dispatch.observe(task.dispatch);
    this.notify(task, "running");
    const lease = new AbortController();
    let renewal: Promise<void> | undefined;
    const renew = async () => {
      // Broker session ownership and database write authority are independent.
      try {
        if (!(await this.repo.renew(task))) lease.abort();
      } catch {
        lease.abort();
      }
      if (!lease.signal.aborted) {
        await heartbeat().catch(() =>
          this.log.warn({ taskId: task.id }, "Kafka heartbeat failed"),
        );
      }
    };
    const timer = setInterval(
      () => {
        if (!renewal && !lease.signal.aborted)
          renewal = renew().finally(() => {
            renewal = undefined;
          });
      },
      Math.min(2000, Math.floor(this.cfg.LEASE_MS / 3)),
    );

    try {
      const start = performance.now();
      const step = stepSchema.safeParse(task.step);
      const type = step.success ? step.data.type : "invalid";
      const result: Result = !step.success
        ? { ok: false, reason: "invalid_step" }
        : task.attempts > this.cfg.MAX_ATTEMPTS
          ? { ok: false, reason: "lease_attempts_exhausted" }
          : await execute(this.cfg, task, step.data, lease.signal);
      const ms = Math.max(0, performance.now() - start);
      m.duration.observe({ type }, ms / 1000);
      clearInterval(timer);
      await renewal;
      // A reaper will requeue uncertain owners. No local write may revive an expired lease.
      const status = lease.signal.aborted
        ? "stale"
        : await this.repo.finish(task, result, ms);
      m.tasks.inc({ type, status });
      if (status === "stale") m.lost.inc();
      else this.notify(task, status);
      if (status === "failed" || status === "stale") {
        this.log.warn(
          {
            taskId: task.id,
            attempt: task.attempts,
            status,
            reason: result.ok ? undefined : result.reason,
          },
          "task ended",
        );
      }
    } finally {
      clearInterval(timer);
      m.active.dec();
    }
  }
}
