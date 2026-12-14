"use client";

import { useState, useRef } from "react";
import {
  Activity,
  ArrowRight,
  CircleAlert,
  GitBranch,
  KeyRound,
  LogOut,
  Play,
  Plus,
  RefreshCw,
  ShieldCheck,
  TriangleAlert,
} from "lucide-react";
import { Builder } from "../components/Builder";
import { Inspector, type Tab } from "../components/Inspector";
import { create, describe, launch, origin, replay, stateFor } from "../lib/api";
import { type Session, useLive } from "../lib/live";
import {
  type Draft,
  type Workflow,
  initial,
  parsePayload,
  validate,
} from "../lib/model";

export default function Page() {
  // If the commit succeeds but its response is lost, retry unchanged input with
  // the same key. A successful response ends this submission.
  const submission = useRef<{ id: string; raw: string; key: string } | null>(
    null,
  );
  const [session, login] = useState<Session | null>(null);
  const [selected, pick] = useState("");
  const [refresh, bump] = useState(0);
  const live = useLive(session, selected, refresh);
  const { state } = live;
  const [saved, select] = useState<Workflow | null>(null);
  const [draft, update] = useState<Draft>(initial);
  const [raw, payload] = useState('{\n  "approved": true\n}');
  const [tab, setTab] = useState<Tab>("Runs");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, inform] = useState("");
  const [version, resetBuilder] = useState(0);
  function choose(id: string) {
    pick(id);
    setTab("Runs");
  }
  function change(workflow: Workflow | null) {
    resetBuilder((n) => n + 1);
    select(workflow);
    setError("");
    inform("");
  }
  function disconnect() {
    submission.current = null;
    login(null);
    change(null);
    choose("");
    live.reset();
    update(initial);
    payload('{\n  "approved": true\n}');
  }
  async function attempt(action: () => Promise<void>) {
    if (busy) return;
    setBusy(true);
    setError("");
    inform("");
    try {
      await action();
      bump((n) => n + 1);
    } catch (e) {
      setError(describe(e));
    } finally {
      setBusy(false);
    }
  }
  async function save() {
    if (!session) return;
    const flow = await create(session.token, validate.parse(draft));
    change(flow);
    inform("Saved " + flow.name + ". Ready to run.");
  }
  const workflows = state?.workflows ?? [];
  return (
    <>
      <header>
        <div className="wrap bar">
          <div className="brand flex items-center">
            <svg width="34" height="34" viewBox="0 0 36 36" aria-hidden="true">
              <rect width="36" height="36" rx="10" fill="#213f34" />
              <path
                d="M7 11 13 5H31L25 11ZM7 20 13 14H26L20 20ZM7 29 13 23H19L13 29Z"
                fill="#bcf87d"
              />
            </svg>
            FlowForge<span className="wordmark">Operations</span>
          </div>
          <div className="flex items-center gap-3">
            <span
              role="status"
              className={"signal " + (live.error ? "stale" : live.channel)}
            >
              {live.error ? "Stale" : live.channel}
            </span>
            {session && (
              <>
                <button
                  title="Refresh"
                  aria-label="Refresh"
                  disabled={busy}
                  className="icon"
                  onClick={() => bump((n) => n + 1)}
                >
                  <RefreshCw size={16} />
                </button>
                <button
                  title="Disconnect"
                  aria-label="Disconnect"
                  disabled={busy}
                  className="icon"
                  onClick={disconnect}
                >
                  <LogOut size={16} />
                </button>
              </>
            )}
          </div>
        </div>
      </header>
      <main className="wrap">
        <div className="heading bar">
          <div>
            <div className="kicker">
              <GitBranch size={14} /> Control plane
            </div>
            <h1>Workflows</h1>
          </div>
          {state && (
            <div className="chooser">
              <select
                aria-label="Select workflow"
                value={saved?.id ?? ""}
                disabled={busy}
                onChange={(e) =>
                  change(workflows.find((w) => w.id === e.target.value) ?? null)
                }
              >
                <option value="">Unsaved draft</option>
                {saved && !workflows.some((w) => w.id === saved.id) && (
                  <option value={saved.id}>{saved.name}</option>
                )}
                {workflows.map((w) => (
                  <option key={w.id} value={w.id}>
                    {w.name} · {w.id.slice(0, 8)}
                  </option>
                ))}
              </select>
              <button
                className="btn light"
                disabled={busy || !saved}
                onClick={() => change(null)}
              >
                <Plus size={16} />
                Draft
              </button>
            </div>
          )}
        </div>
        {(error || live.error) && (
          <div className="message danger" role="alert">
            <CircleAlert size={16} />
            {error || live.error}
          </div>
        )}
        {notice && !error && (
          <div className="message" role="status">
            <ShieldCheck size={16} />
            {notice}
          </div>
        )}
        <div className="columns grid gap-5 items-start">
          <Builder
            key={version}
            draft={saved ?? draft}
            locked={!session}
            readonly={!!saved}
            busy={busy}
            update={update}
            save={() => void attempt(save)}
            copy={() => {
              if (saved) {
                update({
                  name: saved.name.slice(0, 75) + " copy",
                  steps: saved.steps,
                });
                change(null);
              }
            }}
          />
          <aside className="grid gap-5">
            {!session || !state ? (
              <>
                <section className="login sheet">
                  <div className="key">
                    <KeyRound size={21} />
                  </div>
                  <h2>Connect to FlowForge</h2>
                  <p>
                    Enter your admin token to save workflows, run them and
                    inspect failures.
                  </p>
                  <form
                    onSubmit={(e) => {
                      e.preventDefault();
                      const token = String(
                        new FormData(e.currentTarget).get("token") ?? "",
                      ).trim();
                      void attempt(async () => {
                        if (!/^[!-~]{1,2048}$/.test(token))
                          throw new Error("Enter a valid admin token.");
                        const initial = await stateFor(token);
                        login({ token, initial });
                        choose(initial.runs[0]?.id ?? "");
                      });
                    }}
                  >
                    <label>
                      Admin token
                      <input
                        type="password"
                        name="token"
                        autoComplete="off"
                        required
                        placeholder="Paste token"
                        maxLength={2048}
                      />
                    </label>
                    <small>
                      Local setup uses the admin token from{" "}
                      <code>fixtures.sh</code>.
                    </small>
                    <button
                      className="btn primary"
                      type="submit"
                      disabled={busy}
                    >
                      {busy ? "Connecting…" : "Connect"}{" "}
                      <ArrowRight size={16} />
                    </button>
                  </form>
                  <small className="origin">API · {origin}</small>
                </section>
                <section className="tips">
                  <h3>Try the approval flow</h3>
                  <p>
                    Expand a step to edit its routes. In local mock mode, send{" "}
                    <code>{'{"approved": false}'}</code> to take the review
                    branch.
                  </p>
                  <div>
                    <Activity size={16} />
                    Follow transitions in the run timeline.
                  </div>
                  <div>
                    <TriangleAlert size={16} />
                    Test replay with <code>/sink/flaky</code>.
                  </div>
                </section>
              </>
            ) : (
              <>
                {saved && (
                  <section className="sheet launch">
                    <div className="bar">
                      <h2>Start a run</h2>
                      <button
                        className="btn primary"
                        disabled={busy}
                        onClick={() =>
                          void attempt(async () => {
                            const data = parsePayload(raw);
                            if (
                              submission.current?.id !== saved.id ||
                              submission.current.raw !== raw
                            )
                              submission.current = {
                                id: saved.id,
                                raw,
                                key: crypto.randomUUID(),
                              };
                            const run = await launch(
                              session.token,
                              saved.id,
                              data,
                              submission.current.key,
                            );
                            submission.current = null;
                            choose(run.id);
                          })
                        }
                      >
                        <Play size={14} />
                        Run
                      </button>
                    </div>
                    <label>
                      JSON payload
                      <textarea
                        rows={4}
                        maxLength={32768}
                        spellCheck={false}
                        value={raw}
                        onChange={(e) => payload(e.target.value)}
                      />
                    </label>
                  </section>
                )}
                <Inspector
                  state={state}
                  selected={selected}
                  choose={choose}
                  run={live.detail}
                  busy={busy}
                  tab={tab}
                  setTab={setTab}
                  replay={(taskId) =>
                    void attempt(async () => {
                      const result = await replay(session.token, taskId);
                      choose(result.id);
                      inform(
                        "Replay submitted for run " +
                          result.id.slice(0, 8) +
                          ".",
                      );
                    })
                  }
                />
              </>
            )}
          </aside>
        </div>
      </main>
    </>
  );
}
