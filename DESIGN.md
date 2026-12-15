# FlowForge execution design

**Contract.** A successful webhook submission commits one run per workflow and idempotency key. PostgreSQL owns the execution state. Kafka delivers wake-ups at least once. An HTTP receiver can commit one business effect per task if it durably deduplicates the supplied key in the same transaction as its effect. The worker can send multiple HTTP requests, including multiple billable model calls.

```mermaid
flowchart LR
  Hook[Signed webhook] --> API[Express API]
  UI[Next.js inspector] -->|Bearer HTTP| API
  API -->|Prisma transaction| PG[(PostgreSQL)]
  PG -->|Due outbox rows| Relay[Relay in API]
  Relay --> Tasks[Kafka flow.tasks]
  Relay --> Events[Kafka flow.telemetry]
  Relay --> Dead[Kafka flow.dlq]
  Tasks --> Worker[flow-workers consumer group]
  Worker -->|Claim, heartbeat, finish| PG
  Worker -->|Task ID| Sink[HTTP receiver or LLM]
  Events --> Detector[FastAPI anomaly consumer]
  Detector -->|Samples and alerts| PG
  Detector --> Bus[(Redis Pub/Sub)]
  Worker --> Bus
  Bus -->|flow.events| API
  API -->|WebSocket invalidation| UI
  Prom[Prometheus] --> API
  Prom --> Worker
  Prom --> Detector
  Grafana --> Prom
```

## Admission and branching

The public webhook signs `timestamp.workflowId.key.` followed by the exact body bytes using HMAC-SHA256. The API checks a five-minute clock window, compares equal-length digests in constant time, and hashes the original body. A timestamp alone allows replay inside the window. The unique `(workflow_id, idempotency_key)` constraint resolves concurrent copies, with HTTP 409 for different bytes under the same key. The authenticated inspector has its own run endpoint. Both paths use the same transaction.

A definition has 2–24 steps and one leading `webhook_trigger`. Every edge must point forward to a declared, reachable step. The trigger passes its input through. An `ai_agent_step` accepts a strict boolean `approved` and a string `summary`. A negative decision chooses `onFalse` when present, otherwise `next`. An `http_action` sends the prior output to a restricted relative path on one configured origin. Missing successors end the run. A branch selects one successor, so a run needs neither a fan-in barrier nor a sibling cancellation protocol. Concurrent DAG branches would require both.

## Publication and failure boundaries

1. Admission inserts the run, first task and outbox record together. Publishing directly after the database commit would leave an unqueued run if the API died between writes. Publishing before commit could send workers to invisible rows.
2. Each relay locks up to 256 due rows with `FOR UPDATE SKIP LOCKED`. It publishes with `acks=-1` and sets `published_at` only after Kafka confirms the batch. A lost acknowledgement or failed database commit can cause redelivery. Holding locks during network I/O makes this simple but increases connection occupancy when the broker stalls.
3. `flow.tasks` has 16 partitions keyed by run ID. A busy workflow can spread independent runs across partitions. A single run stays on one partition, and PostgreSQL enforces causality even when multiple relays publish out of order. The local telemetry and DLQ topics each use one partition. Local replication factor one leaves broker storage loss outside the guarantee.
4. The worker resolves offsets after handling messages. A duplicate of a completed task cannot claim it. A duplicate during an active lease can be acknowledged safely because the database reaper supplies a fresh wake-up on expiry. The design assumes eventual database and broker recovery and sufficient Kafka retention. Losing an already published message before consumption can leave a pending task stranded. A production deployment needs retention alarms and periodic reconciliation of old pending rows.

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> running: Due row claimed with fresh token
  running --> running: Current owner renews before expiry
  running --> pending: Transient failure or expired lease
  running --> completed: Fenced result and optional child
  running --> failed: Attempt limit reached
  failed --> pending: Operator replays same task ID
  completed --> [*]
```

## Claims and effects

A conditional PostgreSQL update assigns a fresh lease token and increments attempts. Compose uses a 6-second lease. Renewal runs every `min(2000 ms, lease/3)`. The broker heartbeat maintains group membership while the database token grants write authority. Renewal and completion require the same token, running state and an unexpired deadline. A renewal failure aborts local I/O. The receiver might already have committed.

The terminal transaction updates the leased row before creating a child, scheduling another attempt, or closing the run. Its outbox records and the transition commit together. A stale owner changes zero rows. The unique `(run_id, step_id)` constraint prevents a second child for the same step. The reaper scans up to 128 expired leases per pass and atomically requeues them.

The stable task ID is also the HTTP `Idempotency-Key`. The local receiver records each delivery separately, then conditionally inserts one effect under that key. The crash test also audits effect counts by run, which catches accidentally rotating the key on retry. A third-party receiver must offer equivalent semantics and retain keys for the entire replay horizon. A timeout alone cannot distinguish a dropped request from a lost response.

The default limit is three attempts. For failed attempt `a`, equal jitter samples the upper half of `min(30000, 250 × 2^(a−1))` milliseconds. The retry task and outbox row share one eligibility timestamp, releasing the partition instead of sleeping. A terminal failure writes a replayable PostgreSQL DLQ row and a Kafka DLQ event. Replay consumes that row, resets attempts and requeues the same task in one transaction. Malformed Kafka notifications without a usable task ID produce only a quarantine event with partition and offset.

## Visibility and anomaly detection

Redis broadcasts changes after durable state transitions. A disconnected client can miss them. The inspector reloads snapshots on reconnect and refreshes every 12 seconds as a fallback. Slow WebSocket clients are dropped when buffered bytes exceed 128 KiB. There is no durable per-client event history.

Each committed attempt emits an event ID, workflow, run, step, duration, status and retry count. Abandoned attempts without a fenced commit have no telemetry event. The anomaly service serializes each workflow and step series with a PostgreSQL advisory transaction lock, deduplicates event IDs, and commits Kafka offsets after processing. Alerts share the sample transaction. Redis notification remains best effort.

The first 192 samples define a frozen reference. A 16-event trailing window yields median latency, p95 latency, standard deviation of log-transformed durations, failure fraction and mean retry count. A standard scaler and 64-tree Isolation Forest fit the reference alone. Positive negated decision scores indicate unusual windows. Each series emits at most one alert per minute. Cold series lack coverage, a contaminated baseline can hide drift and legitimate regime shifts require a new reference.

`apps/anomaly-engine/benchmark.py` compares event p95, window-median p95 and the forest across seeds 42–51 using held-out synthetic latency shifts. Precision, recall and F1 use event labels at the window's right edge before notification cooldown. Overlapping windows correlate errors. These metrics cannot establish production incident recall or alerts per operator shift.

## Scaling and operations

| Pressure | First symptom | Response and cost |
| --- | --- | --- |
| Slow external receiver | Head-of-line delay within its partition | Bound timeouts and track dispatch separately from action duration. More partitions increase concurrency and rebalance work. |
| More API replicas | Database pools, row locks and relay transactions consume connections | Budget pool totals and monitor unpublished rows. A dedicated relay or CDC adds operational dependencies. |
| More telemetry series | One telemetry partition and repeated model fits limit scoring | Partition by workflow and step, preserving per-series order. Add consumers and checkpoint reference versions before trimming history. |
| Long retention | Outbox, task inputs, deliveries and samples grow without pruning | Define retention, redaction and deduplication horizons together. Deleting idempotency state prematurely can repeat effects. |

The Helm worker HPA defaults to 2–8 replicas and 70% CPU utilization. CPU may stay low while workers wait on HTTP. Enable the optional external lag metric only with a namespace-scoped broker adapter supplying total committed-offset lag for `flow-workers`. The default target is 100 records per worker. The worker's observed `flow_consumer_lag` can freeze during a stall. The chart rejects a maximum above 16 task partitions and stabilizes scale-up for 30 seconds and scale-down for 300 seconds.

See [cluster prerequisites](infra/k8s/README.md) for images, migrations, credentials, TLS and external data services. The local stack uses development secrets and an isolated demo receiver. The API uses one operator token and stores payloads in PostgreSQL. Multi-tenant authorization, backup recovery and regional failover require separate qualification.

## Evidence

Run `bash verify.sh` for disposable Compose checks and `bash infra/k8s/verify.sh` for chart validation. The chaos harness requests 500 independent two-step runs, kills one worker during a committed but unacknowledged delivery, and checks replay separately. Throughput includes restart time. Recovery runs from kill invocation to the first observation of victim completion, including Docker and polling overhead. Dispatch p99 uses the first database claim minus task creation over all 1,000 tasks. The live histogram measures eligibility-to-claim for each attempt, so delayed retries use a different time origin. A single fault run cannot establish sustained throughput or a recovery SLO.
