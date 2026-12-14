import { useState } from "react";
import {
  ArrowRight,
  Bot,
  ChevronDown,
  Copy,
  Globe,
  Plus,
  Save,
  Trash2,
  Webhook,
} from "lucide-react";
import {
  type Draft,
  type Step,
  append,
  edit,
  labels,
  remove,
  routes,
  validate,
} from "../lib/model";

const icons = {
  webhook_trigger: Webhook,
  ai_agent_step: Bot,
  http_action: Globe,
};

function StepFields({
  step,
  targets,
  change,
}: {
  step: Step;
  targets: Step[];
  change: (step: Step) => void;
}) {
  function route(
    label: string,
    target: string | undefined,
    update: (id: string | undefined) => void,
    required = false,
  ) {
    return (
      <label>
        {label}
        <select
          value={target ?? ""}
          onChange={(e) => update(e.target.value || undefined)}
        >
          {!required && <option value="">Finish run</option>}
          {targets.map((s, i) => (
            <option key={i} value={s.id}>
              {s.id}
            </option>
          ))}
        </select>
      </label>
    );
  }
  return (
    <div className="fields grid gap-3">
      <label>
        Step ID
        <input
          maxLength={40}
          autoCapitalize="none"
          spellCheck={false}
          value={step.id}
          onChange={(e) => change({ ...step, id: e.target.value })}
        />
      </label>
      {step.type === "ai_agent_step" && (
        <label>
          Decision prompt
          <textarea
            rows={3}
            maxLength={2000}
            value={step.prompt}
            onChange={(e) => change({ ...step, prompt: e.target.value })}
          />
        </label>
      )}
      {step.type === "http_action" && (
        <div className="duo">
          <label>
            Receiver path
            <input
              value={step.path}
              list="paths"
              onChange={(e) => change({ ...step, path: e.target.value })}
              maxLength={240}
            />
            <datalist id="paths">
              {routes.map((path) => (
                <option key={path}>{path}</option>
              ))}
            </datalist>
          </label>
          <label>
            Timeout · ms
            <input
              type="number"
              value={step.timeoutMs || ""}
              min={100}
              max={10000}
              onChange={(e) =>
                change({ ...step, timeoutMs: Number(e.target.value) })
              }
            />
          </label>
        </div>
      )}
      {step.type === "http_action" && step.path === "/sink/flaky" && (
        <small>
          The local receiver rejects the first three deliveries. Replay the
          failed task in Dead letters.
        </small>
      )}
      {step.type === "ai_agent_step" ? (
        <div className="duo">
          {route("Approved", step.next, (next) => change({ ...step, next }))}
          {route("Declined", step.onFalse, (onFalse) =>
            change({ ...step, onFalse }),
          )}
        </div>
      ) : (
        route(
          "Next step",
          step.next,
          (next) => {
            if (step.type === "webhook_trigger") {
              if (next) change({ ...step, next });
            } else change({ ...step, next });
          },
          step.type === "webhook_trigger",
        )
      )}
    </div>
  );
}

function Summary({ step }: { step: Step }) {
  if (step.type === "http_action")
    return (
      <>
        {step.path} · {step.timeoutMs} ms{step.next && <> → {step.next}</>}
      </>
    );
  if (step.type === "ai_agent_step")
    return (
      <>
        Yes → {step.next ?? "end"} <span className="spacer">/</span> No →{" "}
        {step.onFalse ?? "end"}
      </>
    );
  return (
    <>
      HMAC <ArrowRight size={12} /> {step.next}
    </>
  );
}

export function Builder({
  draft,
  update,
  save,
  locked,
  busy,
  readonly,
  copy,
}: {
  draft: Draft;
  update: (d: Draft) => void;
  save: () => void;
  locked: boolean;
  busy: boolean;
  readonly: boolean;
  copy: () => void;
}) {
  const [active, open] = useState<number | null>(null);
  const validation = validate.safeParse(draft);
  const { steps } = draft;
  function replace(next: Step[]) {
    update({ ...draft, steps: next });
  }
  function add(type: "ai_agent_step" | "http_action") {
    replace(append(steps, type));
    open(steps.length);
  }
  return (
    <section className="sheet" aria-label="Workflow builder">
      <div className="bar">
        <h2>Workflow builder</h2>
        <span className="badge">
          {readonly ? "Saved" : "Draft"} · {steps.length} steps
        </span>
      </div>
      <div className="namefield">
        <label>
          Workflow name
          <input
            value={draft.name}
            disabled={readonly || busy}
            maxLength={80}
            onChange={(e) => update({ ...draft, name: e.target.value })}
          />
        </label>
      </div>
      <div className="board">
        <ol className="nodes">
          {steps.map((step, i) => {
            const Icon = icons[step.type];
            return (
              <li
                key={i}
                className={
                  "node " + step.type + (active === i ? " expanded" : "")
                }
              >
                <button
                  type="button"
                  className="node-button flex items-center"
                  aria-expanded={active === i}
                  onClick={() => open(active === i ? null : i)}
                >
                  <span className="symbol">
                    <Icon size={18} />
                  </span>
                  <span className="min-w-0 grow text-left">
                    <span className="flex items-baseline gap-2 flex-wrap">
                      <strong>{labels[step.type]}</strong>
                      <code className="step-id">{step.id}</code>
                    </span>
                    <span className="route">
                      <Summary step={step} />
                    </span>
                  </span>
                  <ChevronDown size={16} className="chevron" />
                </button>
                {active === i && (
                  <fieldset disabled={readonly || busy}>
                    <StepFields
                      step={step}
                      targets={steps.slice(i + 1)}
                      change={(replacement) =>
                        replace(edit(steps, i, replacement))
                      }
                    />
                    {!readonly && i > 0 && steps.length > 2 && (
                      <button
                        className="link danger"
                        onClick={() => {
                          replace(remove(steps, i));
                          open(null);
                        }}
                      >
                        <Trash2 size={14} />
                        Remove step
                      </button>
                    )}
                  </fieldset>
                )}
              </li>
            );
          })}
        </ol>
        {!readonly && (
          <div className="append flex flex-wrap gap-2">
            <button
              className="btn light"
              disabled={busy || steps.length >= 24}
              onClick={() => add("ai_agent_step")}
            >
              <Plus size={14} />
              AI decision
            </button>
            <button
              className="btn light"
              disabled={busy || steps.length >= 24}
              onClick={() => add("http_action")}
            >
              <Plus size={14} />
              HTTP action
            </button>
          </div>
        )}
      </div>
      <div className="sheet-footer">
        {readonly ? (
          <button className="btn light" disabled={busy} onClick={copy}>
            <Copy size={15} />
            Duplicate to edit
          </button>
        ) : (
          <>
            <small role="status">
              {!validation.success
                ? validation.error.issues[0]?.message
                : locked
                  ? "Connect to save this draft."
                  : "Saving creates a new workflow."}
            </small>
            <button
              disabled={locked || busy || !validation.success}
              className="btn primary"
              onClick={save}
            >
              <Save size={15} />
              Save workflow
            </button>
          </>
        )}
      </div>
    </section>
  );
}
