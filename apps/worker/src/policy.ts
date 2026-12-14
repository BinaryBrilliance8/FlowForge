import { z } from "zod";

const httpUrl = z.url({ protocol: /^https?$/ }).refine((raw) => {
  const url = URL.parse(raw); if (!url) return false;
  return !url.username && !url.password && !url.hash;
});
export const settings = z
  .object({
    DATABASE_URL: z.url({ protocol: /^postgres(ql)?$/ }),
    REDIS_URL: z.url({ protocol: /^rediss?$/ }),
    KAFKA_BROKERS: z
      .string()
      .transform((s) => s.split(",").map((x) => x.trim()))
      .pipe(z.array(z.string().min(1)).min(1)),
    ACTION_ORIGIN: httpUrl.refine((raw) => {
      const url = URL.parse(raw); if (!url) return false;
      return url.pathname === "/" && !url.search;
    }),
    MOCK_LLM: z
      .enum(["true", "false"])
      .default("true")
      .transform((v) => v === "true"),
    LLM_URL: z.union([httpUrl, z.literal("")]).optional(),
    LLM_KEY: z.string().optional(),
    LLM_MODEL: z.string().min(1).default("auto"),
    LEASE_MS: z.coerce.number().int().min(1500).max(300000).default(6000),
    MAX_ATTEMPTS: z.coerce.number().int().min(1).max(20).default(3),
    WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(64).default(12),
    WORKER_PORT: z.coerce.number().int().min(1).max(65535).default(8081),
  })
  .refine(
    (c) => c.MOCK_LLM || Boolean(c.LLM_URL && c.LLM_KEY),
    "Live LLM needs LLM_URL and LLM_KEY",
  );
export type Settings = z.infer<typeof settings>;

const id = z.string().min(1).max(128);
export const notification = z.strictObject({ taskId: z.uuid() });
export const stepSchema = z.discriminatedUnion("type", [
  z.object({ id, type: z.literal("webhook_trigger"), next: id }),
  z.object({
    id,
    type: z.literal("ai_agent_step"),
    prompt: z.string().min(1).max(16384),
    next: id.optional(),
    onFalse: id.optional(),
  }),
  z.object({
    id,
    type: z.literal("http_action"),
    // Only relative routes on the operator-selected host. No encoded delimiters or dot segments.
    path: z
      .string()
      .max(256)
      .regex(/^\/[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/),
    timeoutMs: z.number().int().min(1).max(60000),
    next: id.optional(),
  }),
]);
export type Step = z.infer<typeof stepSchema>;
export const decision = z
  .object({ approved: z.boolean(), summary: z.string().min(1).max(4096) })
  .strict();
export type Result =
  | { ok: true; output: unknown; next?: string | undefined }
  | { ok: false; reason: string };

export function nextId(step: Step, output: unknown) {
  if (step.type === "ai_agent_step" && !decision.parse(output).approved)
    return step.onFalse ?? step.next;
  return step.next;
}

// Equal jitter avoids synchronized bursts. No retry runs in the consumer loop.
export function retryDelay(attempt: number, rand = Math.random()) {
  const ceiling = Math.min(30000, 250 * 2 ** (attempt - 1));
  return Math.floor((ceiling * (1 + rand)) / 2);
}
