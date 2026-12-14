CREATE TABLE workflows (
 id text PRIMARY KEY, name text NOT NULL, steps jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE runs (
 id text PRIMARY KEY, workflow_id text NOT NULL REFERENCES workflows, payload jsonb NOT NULL,
 idempotency_key text NOT NULL, payload_hash text NOT NULL,
 status text NOT NULL DEFAULT 'running' CHECK (status IN ('running','completed','failed')),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(workflow_id,idempotency_key)
);
CREATE INDEX runs_recent ON runs(created_at DESC);
CREATE TABLE tasks (
 id text PRIMARY KEY, run_id text NOT NULL REFERENCES runs, step_id text NOT NULL, input jsonb NOT NULL,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','running','completed','failed')),
 first_claimed_at timestamptz,attempts int NOT NULL DEFAULT 0,lease_token text, lease_until timestamptz,
 available_at timestamptz NOT NULL DEFAULT now(),output jsonb,error text,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(run_id,step_id)
);
CREATE INDEX expiring ON tasks(lease_until) WHERE status='running';
CREATE TABLE outbox (
 id bigserial PRIMARY KEY, topic text NOT NULL,key text NOT NULL,payload jsonb NOT NULL,
 available_at timestamptz NOT NULL DEFAULT now(),published_at timestamptz
);
CREATE INDEX due ON outbox(available_at,id) WHERE published_at IS NULL;
CREATE TABLE dlq (
 task_id text PRIMARY KEY REFERENCES tasks, error text NOT NULL,created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE alerts (
 id text PRIMARY KEY,run_id text NOT NULL,step_id text NOT NULL,score double precision NOT NULL,detail text NOT NULL,created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE telemetry_samples (
 seq bigserial PRIMARY KEY,event_id text UNIQUE NOT NULL,step_id text NOT NULL,duration_ms double precision NOT NULL,
 failed boolean NOT NULL,retry_count integer NOT NULL,created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX telemetry_step_seq ON telemetry_samples(step_id,seq DESC);

-- This receiver counts HTTP deliveries separately from committed business effects.
-- A new idempotency key on a retry would create a genuine duplicate visible to the audit.
CREATE TABLE deliveries (
 request_id bigserial PRIMARY KEY, effect_key text NOT NULL, run_id text NOT NULL, step_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX deliveries_key ON deliveries(effect_key);
CREATE TABLE effects (
 effect_key text PRIMARY KEY, run_id text NOT NULL, step_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX effects_run ON effects(run_id);
