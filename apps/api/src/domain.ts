import { createHmac, timingSafeEqual } from "node:crypto";
import { z } from "zod";

const id = z.string().regex(/^[a-z][a-z0-9_-]{0,39}$/);
const step = z.discriminatedUnion("type", [
  z.strictObject({ id, type: z.literal("webhook_trigger"), next: id }),
  z.strictObject({
    id,
    type: z.literal("ai_agent_step"),
    prompt: z.string().trim().min(1).max(2000),
    next: id.optional(),
    onFalse: id.optional(),
  }),
  z.strictObject({
    id,
    type: z.literal("http_action"),
    path: z
      .string()
      .regex(/^\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/)
      .max(240),
    timeoutMs: z.int().min(100).max(10000),
    next: id.optional(),
  }),
]);
export const workflow = z
  .strictObject({
    name: z.string().trim().min(1).max(80),
    steps: z.array(step).min(2).max(24),
  })
  .refine(({ steps }) => {
    const pos = new Map(steps.map((s, i) => [s.id, i]));
    const reachable = new Set([steps[0]?.id]);
    return (
      pos.size === steps.length &&
      steps.every((s, i) => {
        if (
          !reachable.has(s.id) ||
          (s.type === "webhook_trigger") !== (i === 0)
        )
          return false;
        for (const edge of [
          s.next,
          s.type === "ai_agent_step" ? s.onFalse : undefined,
        ]) {
          if (edge === undefined) continue;
          if ((pos.get(edge) ?? -1) <= i) return false;
          reachable.add(edge);
        }
        return true;
      })
    );
  }, "Use one trigger and a connected graph with forward edges only");
export const payload = z.record(z.string(), z.json());
export const keySchema = z.string().regex(/^[\w.-]{1,120}$/);
export class Fault extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}
export function equal(a: string, b: string) {
  const x = Buffer.from(a),
    y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}
// Bind the timestamp, destination and deduplication key as well as the exact wire bytes.
export function authentic(
  secret: string,
  ts: string,
  workflowId: string,
  key: string,
  raw: Buffer,
  signature: string,
  now = Date.now(),
) {
  if (!/^\d{10}$/.test(ts) || Math.abs(now / 1000 - Number(ts)) > 300)
    return false;
  const expected = createHmac("sha256", secret)
    .update([ts, workflowId, key, ""].join("."))
    .update(raw)
    .digest("hex");
  return equal(signature, expected);
}
