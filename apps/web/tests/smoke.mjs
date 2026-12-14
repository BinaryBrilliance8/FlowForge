// Check the final Docker stage, including paths under the monorepo standalone root.
// Run after Compose starts: node apps/web/tests/smoke.mjs http://127.0.0.1:3090
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { z } from "zod";

const base = process.argv[2]
  ? z
      .string()
      .regex(/^http:\/\/(?:localhost|127\.0\.0\.1|web):\d{1,5}$/)
      .parse(process.argv[2])
  : null;
const root = new URL("../.next/standalone/apps/web/.next/", import.meta.url);
async function content(path) {
  if (!base)
    return readFile(
      new URL(
        path === "/" ? "server/app/index.html" : path.slice("/_next/".length),
        root,
      ),
      "utf8",
    );
  const res = await fetch(base + path, {
    redirect: "error",
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(res.status, 200, path);
  if (path === "/") assert.equal(res.headers.get("x-frame-options"), "DENY");
  return res.text();
}

const html = await content("/");
for (const text of [
  "Connect to FlowForge",
  "Workflow builder",
  "/sink/review",
  "Admin token",
])
  assert.ok(html.includes(text), text);
const paths = new Set(
  [...html.matchAll(/(?:href|src)="(\/_next\/static\/[\w\-./]+)"/g)].map(
    (m) => m[1],
  ),
);
assert.ok(paths.size >= 3);
for (const path of paths) assert.ok((await content(path)).length > 0, path);
console.log(
  base ?? "standalone files",
  "web controls and",
  paths.size,
  "static assets passed",
);
