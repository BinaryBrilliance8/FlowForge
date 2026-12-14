import {
  Activity,
  AlertTriangle,
  Check,
  Clock,
  Loader,
  RotateCcw,
  X,
} from "lucide-react";
import { type Snapshot, type Detail } from "../lib/api";
import { labels } from "../lib/model";

function Stamp({ iso }: { iso: string }) {
  return (
    <time title={iso} dateTime={iso}>
      {new Date(iso).toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })}
    </time>
  );
}
function Status({ status }: { status: string }) {
  const tone =
    ["pending", "completed", "running", "failed"].find((s) => s === status) ??
    "unknown";
  return <span className={"tag " + tone}>{status}</span>;
}
function Timeline({ state, run }: { state: Snapshot; run: Detail }) {
  const workflow = state.workflows.find((w) => w.id === run.workflowId);
  return (
    <div className="timeline">
      <div className="bar">
        <h3>
          {workflow?.name ?? "Run"} <Status status={run.status} />
        </h3>
      </div>
      <code>{run.id}</code>
      <details>
        <summary>Input payload</summary>
        <pre>{JSON.stringify(run.payload, null, 2)}</pre>
      </details>
      {run.tasks.length === 0 && <p>Waiting for the first task…</p>}
      <ol>
        {run.tasks.map((task) => {
          const type = workflow?.steps.find((s) => s.id === task.stepId)?.type;
          const Icon =
            task.status === "completed"
              ? Check
              : task.status === "failed"
                ? X
                : task.status === "running"
                  ? Loader
                  : Clock;
          return (
            <li key={task.id}>
              <span className={"dot " + task.status}>
                <Icon size={14} />
              </span>
              <div className="grow min-w-0">
                <div className="flex justify-between items-center flex-wrap gap-2">
                  <strong>{task.stepId}</strong>
                  <Status status={task.status} />
                </div>
                <small>
                  {type ? labels[type] + " · " : ""}
                  {task.attempts} {task.attempts === 1 ? "attempt" : "attempts"}{" "}
                  · <Stamp iso={task.updatedAt} />
                </small>
                {task.error && <p className="danger">{task.error}</p>}
                <details>
                  <summary>Step data</summary>
                  <pre>
                    {JSON.stringify(
                      { input: task.input, output: task.output },
                      null,
                      2,
                    )}
                  </pre>
                </details>
              </div>
            </li>
          );
        })}
      </ol>
    </div>
  );
}

export const tabs = ["Runs", "Dead letters", "Alerts"] as const;
export type Tab = (typeof tabs)[number];
export function Inspector({
  state,
  selected,
  choose,
  run,
  replay,
  busy,
  tab,
  setTab,
}: {
  state: Snapshot;
  selected: string;
  choose: (id: string) => void;
  run: Detail | null;
  replay: (id: string) => void;
  busy: boolean;
  tab: Tab;
  setTab: (t: Tab) => void;
}) {
  const counts = {
    Runs: state.runs.length,
    "Dead letters": state.dlq.length,
    Alerts: state.alerts.length,
  };
  return (
    <section className="sheet inspector" aria-label="Run inspector">
      <div className="tabs flex">
        {tabs.map((t) => (
          <button key={t} onClick={() => setTab(t)} aria-pressed={t === tab}>
            {t} <span>{counts[t]}</span>
          </button>
        ))}
      </div>
      {tab === "Runs" && (
        <>
          {(state.runs.length > 0 || selected) && (
            <label className="run-picker">
              Recent runs
              <select value={selected} onChange={(e) => choose(e.target.value)}>
                {!selected && <option value="">Choose a run</option>}
                {selected && !state.runs.some((r) => r.id === selected) && (
                  <option value={selected}>{selected}</option>
                )}
                {state.runs.map((r) => (
                  <option key={r.id} value={r.id}>
                    {r.id.slice(0, 8)} ·{" "}
                    {state.workflows.find((w) => w.id === r.workflowId)?.name ??
                      r.workflowId}{" "}
                    · {r.status}
                  </option>
                ))}
              </select>
            </label>
          )}
          {run ? (
            <Timeline run={run} state={state} />
          ) : selected ? (
            <p className="empty">Loading timeline…</p>
          ) : (
            <div className="empty">
              <Activity size={26} />
              <h3>No run selected</h3>
              <p>
                Launch a workflow or choose a recent run to see each task here.
              </p>
            </div>
          )}
        </>
      )}
      {tab === "Dead letters" &&
        state.dlq.map((d) => (
          <article key={d.taskId}>
            <h3>{d.stepId}</h3>
            <button className="link" onClick={() => choose(d.runId)}>
              Run {d.runId.slice(0, 8)}
            </button>
            <p className="danger">{d.error}</p>
            <div className="bar">
              <Stamp iso={d.createdAt} />
              <button
                className="btn light"
                disabled={busy}
                onClick={() => replay(d.taskId)}
              >
                <RotateCcw size={14} />
                Replay
              </button>
            </div>
          </article>
        ))}
      {tab === "Alerts" &&
        state.alerts.map((a, i) => (
          <article key={a.runId + "-" + a.stepId + "-" + i}>
            <h3>
              <AlertTriangle size={15} />
              {a.stepId}
              <span className="badge">Score {a.score.toFixed(3)}</span>
            </h3>
            <p>{a.detail}</p>
            <div className="bar">
              <button className="link" onClick={() => choose(a.runId)}>
                Run {a.runId.slice(0, 8)}
              </button>
              <Stamp iso={a.createdAt} />
            </div>
          </article>
        ))}
      {tab !== "Runs" && !counts[tab] && (
        <div className="empty">
          <Check size={26} />
          <h3>{tab === "Alerts" ? "No anomaly alerts" : "No dead letters"}</h3>
        </div>
      )}
    </section>
  );
}
