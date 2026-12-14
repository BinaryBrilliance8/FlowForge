import { z } from "zod";
import {
  decision,
  nextId,
  type Settings,
  type Step,
  type Result,
} from "./policy.js";

const chat = z.object({
  choices: z
    .array(z.object({ message: z.object({ content: z.string() }) }))
    .min(1),
});
const inputShape = z.object({ approved: z.boolean().optional() });

class ActionError extends Error {}

// Reject upstream data that PostgreSQL JSONB cannot store. Never turn a bad
// response into a transaction failure that would stall the entire partition.
function checkOutput(value: unknown, depth = 0): void {
  if (
    depth > 48 ||
    (typeof value === "string" && /[\u0000\uD800-\uDFFF]/u.test(value)) ||
    (typeof value === "number" && !Number.isFinite(value))
  ) {
    throw new ActionError("invalid_response");
  }
  if (value && typeof value === "object") {
    for (const [k, v] of Object.entries(value)) {
      checkOutput(k, depth + 1);
      checkOutput(v, depth + 1);
    }
  }
}

// Enforce the ceiling on bytes delivered by fetch, including after decompression.
async function post(
  url: URL,
  data: unknown,
  headers: Record<string, string>,
  signal: AbortSignal,
): Promise<unknown> {
  const response = await fetch(url, {
    method: "POST",
    redirect: "manual",
    signal,
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(data),
  });
  if (!response.ok || !response.body) {
    await response.body?.cancel();
    throw new ActionError("http_" + response.status);
  }
  const reader = response.body.getReader(),
    chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      bytes += part.value.byteLength;
      if (bytes > 65536) throw new ActionError("oversized_response");
      chunks.push(part.value);
    }
    return JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)),
    ) as unknown;
  } finally {
    await reader.cancel().catch(() => {});
  }
}

type Work = { id: string; runId: string; input: unknown };
export async function execute(
  cfg: Settings,
  task: Work,
  step: Step,
  lease: AbortSignal,
): Promise<Result> {
  const timeout = AbortSignal.timeout(
    step.type === "http_action" ? step.timeoutMs : 15000,
  );
  const signal = AbortSignal.any([lease, timeout]);
  const headers = { "Idempotency-Key": task.id };
  try {
    signal.throwIfAborted();
    let output: unknown;
    switch (step.type) {
      case "webhook_trigger":
        output = task.input;
        break;
      case "ai_agent_step": {
        if (cfg.MOCK_LLM) {
          const approved =
            inputShape.safeParse(task.input).data?.approved !== false;
          output = {
            approved,
            summary: approved
              ? "Approved by local policy"
              : "Review requested by local policy",
          };
          break;
        }
        const result = await post(
          new URL(cfg.LLM_URL!),
          {
            model: cfg.LLM_MODEL,
            temperature: 0,
            stream: false,
            messages: [
              {
                role: "system",
                content:
                  step.prompt +
                  "\nReturn only a JSON object with keys approved (boolean) and summary (nonempty string).",
              },
              { role: "user", content: JSON.stringify(task.input) },
            ],
          },
          { ...headers, Authorization: "Bearer " + cfg.LLM_KEY },
          signal,
        );
        const content = chat.parse(result).choices[0]!.message.content;
        output = decision.parse(JSON.parse(content));
        break;
      }
      case "http_action": {
        const origin = new URL(cfg.ACTION_ORIGIN);
        const target = new URL(step.path, origin);
        if (target.origin !== origin.origin)
          throw new ActionError("untrusted_destination");
        output = await post(
          target,
          { runId: task.runId, stepId: step.id, input: task.input },
          headers,
          signal,
        );
        break;
      }
    }
    if (step.type !== "webhook_trigger") checkOutput(output);
    return { ok: true, output, next: nextId(step, output) };
  } catch (e) {
    if (lease.aborted) return { ok: false, reason: "lease_lost" };
    if (timeout.aborted) return { ok: false, reason: "timeout" };
    if (e instanceof ActionError) return { ok: false, reason: e.message };
    if (e instanceof SyntaxError || e instanceof z.ZodError)
      return { ok: false, reason: "invalid_response" };
    // Avoid persisting raw provider response text, URLs or bearer tokens.
    return { ok: false, reason: "transport" };
  }
}
