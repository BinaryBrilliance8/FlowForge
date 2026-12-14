import { z } from "zod";
import { workflow } from "./model";

const run = z.object({
  id: z.string(),
  workflowId: z.string(),
  status: z.enum(["running", "completed", "failed"]),
  payload: z.record(z.string(), z.unknown()),
  createdAt: z.iso.datetime(),
  updatedAt: z.iso.datetime(),
});
const task = z.object({
  id: z.string(),
  stepId: z.string(),
  status: z.enum(["pending", "running", "completed", "failed"]),
  attempts: z.number().int(),
  input: z.unknown(),
  output: z.unknown(),
  error: z.string().nullish(),
  createdAt: z.iso.datetime(),
  updatedAt: z.iso.datetime(),
});
export const runDetail = run.extend({ tasks: z.array(task) });
export const snapshot = z.object({
  workflows: z.array(workflow),
  runs: z.array(run),
  dlq: z.array(
    z.object({
      taskId: z.string(),
      runId: z.string(),
      stepId: z.string(),
      error: z.string(),
      createdAt: z.iso.datetime(),
    }),
  ),
  alerts: z.array(
    z.object({
      runId: z.string(),
      stepId: z.string(),
      score: z.number().finite(),
      detail: z.string(),
      createdAt: z.iso.datetime(),
    }),
  ),
});
export type Snapshot = z.infer<typeof snapshot>;
export type Detail = z.infer<typeof runDetail>;

const url = new URL(
  z
    .url({ protocol: /^https?$/ })
    .parse(process.env.NEXT_PUBLIC_API_URL || "http://127.0.0.1:8090"),
);
if (
  url.username ||
  url.password ||
  url.search ||
  url.hash ||
  url.pathname !== "/"
)
  throw new Error("NEXT_PUBLIC_API_URL must be an HTTP(S) origin.");
export const origin = url.origin;
export const ws = origin.replace(/^http/, "ws") + "/ws";
const identifier = z.object({ id: z.string().min(1) });
const refused = z.object({ error: z.string() });

export async function request<T>(
  token: string,
  path: string,
  output: z.ZodType<T>,
  data?: unknown,
  signal?: AbortSignal,
  idempotencyKey?: string,
): Promise<T> {
  const timeout = AbortSignal.timeout(15000);
  const response = await fetch(origin + "/api/" + path, {
    method: data === undefined ? "GET" : "POST",
    headers: {
      Authorization: "Bearer " + token,
      ...(idempotencyKey ? { "Idempotency-Key": idempotencyKey } : {}),
      ...(data === undefined ? {} : { "Content-Type": "application/json" }),
    },
    body: data === undefined ? undefined : JSON.stringify(data),
    signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    redirect: "error",
    credentials: "omit",
    cache: "no-store",
  });
  const body: unknown = await response.json();
  if (!response.ok) {
    const failure = refused.safeParse(body);
    throw new Error(
      failure.success
        ? failure.data.error
        : "Request failed (" + response.status + ")",
    );
  }
  const result = output.safeParse(body);
  if (!result.success) {
    const field = result.error.issues[0]?.path.join(".");
    throw new Error("Unexpected API response" + (field ? " at " + field : ""));
  }
  return result.data;
}

export const stateFor = (token: string, signal?: AbortSignal) =>
  request(token, "state", snapshot, undefined, signal);
export const runFor = (token: string, id: string, signal: AbortSignal) =>
  request(
    token,
    "runs/" + encodeURIComponent(id),
    runDetail,
    undefined,
    signal,
  );
export const create = (token: string, data: unknown) =>
  request(token, "workflows", workflow, data);
export const launch = (token: string, id: string, data: unknown, key: string) =>
  request(
    token,
    "workflows/" + encodeURIComponent(id) + "/run",
    identifier,
    data,
    undefined,
    key,
  );
export const replay = (token: string, id: string) =>
  request(token, "dlq/" + encodeURIComponent(id) + "/replay", identifier, {});

export function describe(err: unknown) {
  if (err instanceof TypeError)
    return "Could not reach " + origin + ". Check the API and allowed origin.";
  return err instanceof Error
    ? err.message
    : "The operation failed. Refresh and try again.";
}
