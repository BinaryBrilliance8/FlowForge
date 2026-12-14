import { z } from "zod";

const id = z
  .string()
  .regex(
    /^[a-z][a-z0-9_-]{0,39}$/,
    "Step IDs must start with a lowercase letter and use up to 40 lowercase letters, digits, _ or -.",
  );
export const routes = ["/sink/deliver", "/sink/review", "/sink/flaky"] as const;
const step = z.discriminatedUnion("type", [
  z.object({ id, type: z.literal("webhook_trigger"), next: id }),
  z.object({
    id,
    type: z.literal("ai_agent_step"),
    prompt: z.string().trim().min(1).max(2000),
    next: id.optional(),
    onFalse: id.optional(),
  }),
  z.object({
    id,
    type: z.literal("http_action"),
    path: z
      .string()
      .regex(
        /^\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/,
        "Use a relative HTTP path, such as /sink/deliver.",
      )
      .max(240),
    timeoutMs: z.int().min(100).max(10000),
    next: id.optional(),
  }),
]);
export const definition = z.object({
  name: z.string().trim().min(1, "Give the workflow a name.").max(80),
  steps: z
    .array(step)
    .min(2, "Add an action or decision after the trigger.")
    .max(24),
});
export const workflow = definition.extend({ id: z.string() });
export type Workflow = z.infer<typeof workflow>;
export type Draft = z.infer<typeof definition>;
export type Step = Draft["steps"][number];

export const validate = definition.superRefine((value, ctx) => {
  const reached = new Set([value.steps[0]?.id]);
  const order = new Map(value.steps.map((s, i) => [s.id, i]));
  function invalid(message: string) {
    ctx.addIssue({ code: "custom", message });
  }
  if (order.size !== value.steps.length)
    invalid("Each step must have a unique ID.");
  for (const [i, s] of value.steps.entries()) {
    if ((i === 0) !== (s.type === "webhook_trigger"))
      invalid("Use a single webhook trigger in the first position.");
    if (!reached.has(s.id)) invalid("Connect an earlier step to " + s.id + ".");
    const targets = [
      s.next,
      s.type === "ai_agent_step" ? s.onFalse : undefined,
    ];
    for (const target of targets) {
      if (!target) continue;
      if ((order.get(target) ?? -1) <= i)
        invalid("Routes from " + s.id + " must point to a later step.");
      reached.add(target);
    }
  }
});

export const initial: Draft = {
  name: "Approval routing",
  steps: [
    { id: "incoming", type: "webhook_trigger", next: "decision" },
    {
      id: "decision",
      type: "ai_agent_step",
      prompt:
        "Approve when the request meets the policy. Return a boolean approved field.",
      next: "deliver",
      onFalse: "review",
    },
    {
      id: "deliver",
      type: "http_action",
      path: "/sink/deliver",
      timeoutMs: 3000,
    },
    {
      id: "review",
      type: "http_action",
      path: "/sink/review",
      timeoutMs: 3000,
    },
  ],
};

export const labels = {
  webhook_trigger: "Webhook",
  ai_agent_step: "AI decision",
  http_action: "HTTP action",
};

export function edit(steps: Step[], index: number, replacement: Step): Step[] {
  const prior = steps[index]?.id;
  return steps.map((s, i) => {
    if (i === index) return replacement;
    if (prior === undefined || prior === replacement.id) return s;
    const updated = { ...s };
    if (updated.next === prior) updated.next = replacement.id;
    if (updated.type === "ai_agent_step" && updated.onFalse === prior)
      updated.onFalse = replacement.id;
    return updated;
  });
}
export function remove(steps: Step[], index: number): Step[] {
  const removed = steps[index];
  if (!removed || index === 0 || steps.length === 2) return steps;
  const next = removed.next;
  return steps
    .filter((_, i) => i !== index)
    .map((s) => {
      const updated = { ...s };
      if (updated.next === removed.id) {
        if (updated.type === "webhook_trigger")
          updated.next = next ?? (index === 1 ? steps[2] : steps[1])!.id;
        else updated.next = next;
      }
      if (updated.type === "ai_agent_step" && updated.onFalse === removed.id)
        updated.onFalse = next;
      return updated;
    });
}
export function append(steps: Step[], type: "ai_agent_step" | "http_action") {
  let n = steps.length;
  while (steps.some((s) => s.id === "step_" + n)) n++;
  const id = "step_" + n;
  const step: Step =
    type === "http_action"
      ? { id, type, path: "/sink/deliver", timeoutMs: 3000 }
      : { id, type, prompt: "Return an approved boolean for this request." };
  const last = steps[steps.length - 1];
  return last ? [...steps.slice(0, -1), { ...last, next: id }, step] : steps;
}
export function parsePayload(raw: string) {
  try {
    return z.record(z.string(), z.json()).parse(JSON.parse(raw) as unknown);
  } catch {
    throw new Error("Payload must be a valid JSON object.");
  }
}
