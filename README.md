# FlowForge

A workflow engine backed by PostgreSQL, Kafka, Redis and a live Next.js inspector. Every workflow starts with a signed webhook. It can branch on a validated AI decision and send HTTP actions to an operator-selected origin. The outbox survives a relay restart. Leases, fencing and durable idempotency keys handle worker restarts.

## Run a workflow

```bash
source fixtures.sh
docker compose up -d --build --wait
printf '%s\n' "$ADMIN_TOKEN"
```

Open [the inspector](http://127.0.0.1:3090) using the printed local demo token. Create the proposed review workflow. Run with `{"approved":false}` to exercise the review branch. Change an action path to `/sink/flaky` in a new workflow to see three failed deliveries. Replay the dead letter to observe the fourth delivery succeed. [Grafana](http://127.0.0.1:3010) and [Prometheus](http://127.0.0.1:9091) provide the service metrics. Stop with `docker compose down`.

For external triggers, see [the signed client](chaos/kill_worker.mjs). POST the exact JSON bytes to `/hooks/<workflowId>`. Include Idempotency-Key, X-Timestamp in Unix seconds and X-Signature as a lowercase HMAC-SHA256 hex digest over timestamp, workflow ID, key and raw JSON joined by dots. The five-minute timestamp window, workflow-scoped unique key and byte hash cover delayed and conflicting deliveries.

## Reproduce

With Bash, Node 24 and Docker Compose v2 on a local Linux Docker engine, free the demo ports and run `bash verify.sh`. It builds all packages, uses a disposable Compose project, tests PostgreSQL rollback, lease recovery, branching, signed duplicate submissions, Redis to WebSocket delivery, Kafka telemetry and the anomaly alert, then forcibly stops and restarts the fixture worker. It also tests graceful shutdown. Results are written under `reports/local`. Run `bash infra/k8s/verify.sh` separately with Helm 3 and kubeconform. The [workflow](.github/workflows/ci.yml) pins the verification tools.

## Observed results

[Hosted Docker verification](https://github.com/BinaryBrilliance8/FlowForge/actions/runs/49370685099) at `7175ccb` on Ubuntu. The development Mac lacked Docker. The [recorded fault run](reports/verified/chaos.json) used one worker, one broker, 500 concurrent two-step submissions and a SIGKILL during a deliberately delayed acknowledgement. Run `bash chaos/kill_worker_test.sh` on the default, disposable Compose stack to repeat just this fault. It intentionally interrupts the worker.

| Measure | Result |
|---|---:|
| Completed workflows | 500 / 500 |
| Missing / duplicate committed effects | 0 / 0 |
| HTTP deliveries / effects for the interrupted task | 2 / 1 |
| Victim recovery including polling | 10.827 s |
| Completed workflows per second including restart | 16.77 |
| Creation to first claim p99, 1,000 steps | 23,335.776 ms |
| Dead-letter replay | passed |

The high p99 includes the stall and backlog after killing the only worker. This run measures recovery under disruption. It establishes no steady-state capacity or latency guarantee. The receiver enforces a unique business effect per task ID. A receiver that ignores the idempotency key can duplicate an effect.

Run `docker compose exec -T anomaly-engine python benchmark.py` for the [synthetic drift benchmark](reports/verified/benchmark.json). Ten deterministic seeds produced 40,960 held-out events, including 7,680 positives.

| Detector | Precision | Recall | F1 |
|---|---:|---:|---:|
| Static p95 | .737785 | .589844 | .655572 |
| Sliding median p95 | .642599 | .878385 | .742216 |
| Isolation Forest | .507306 | .840885 | .632827 |

The sliding median won on latency-only drift. The live scorer uses Isolation Forest to explore more features, with a material false-positive cost in this test.

## Boundaries

The demo uses disposable credentials, mock inference, a working local receiving ledger and a single Kafka broker. Before deployment, rotate secrets and remove fixtures, provision authenticated dependencies and a durable idempotent receiver. Set MOCK_LLM=false and configure LLM_URL, LLM_KEY and LLM_MODEL for a compatible live endpoint. No paid API or live cluster was used. The [rendered manifests](reports/verified/manifests.yaml) passed validation. See [cluster prerequisites](infra/k8s/README.md), [design](DESIGN.md) and [interview guide](INTERVIEW_DEEP_DIVE.md).
