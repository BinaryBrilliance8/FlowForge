# Deploying FlowForge

The chart manages the API, workers, inspector, anomaly consumer and internal Services. Infrastructure credentials and TLS certificates stay outside the chart by default. The `.test` hostnames and local image tags in `values.yaml` are for rendering and must be overridden before installation.

## Validate without a cluster

From the repository root, install Helm 3 and kubeconform on PATH, then run the checks below.

```sh
bash infra/k8s/verify.sh
helm template proof infra/k8s --kube-version 1.32.0 > reports/local/manifests.yaml
```

Validation covers the default CPU autoscaler and a second render with external lag and a disposable Secret. It also checks rejection of an incomplete Secret and a worker replica maximum above the available task partitions. kubeconform retrieves public Kubernetes 1.32 schemas. These checks cannot establish that a cluster schedules pods, supplies secrets or scales workers.

## Cluster prerequisites

1. Supply dedicated PostgreSQL, Redis and Kafka endpoints. Apply `apps/api/prisma/migrations/001_init/migration.sql` once to an empty application database. Use a standard libpq URI shared by Prisma, pg and psycopg. Keep Prisma-specific parameters out of that URI. Reserve a dedicated namespace and data stores per installation because topic, consumer group and channel names are shared.
2. Pre-create the Kafka topics `flow.tasks` (16 partitions), `flow.telemetry` (1) and `flow.dlq` (1) with a replication policy suited to the cluster. The local API bootstrap requests one replica when a topic is absent. The app clients use plaintext Kafka listeners. Isolate these behind authenticated transport, for example a service mesh with mutual TLS. Block cross-namespace access to internal ports.
3. Build the root Dockerfile target `backend` once for both API and worker, target `frontend` for the inspector, and `apps/anomaly-engine/Dockerfile` from its own directory for the detector. Publish immutable image references and configure `images.api`, `images.worker`, `images.web` and `images.anomaly`. Build the web bundle with `NEXT_PUBLIC_API_URL` set to the HTTPS origin of the configured ingress. The ingress routes `/api`, `/hooks` and `/ws` to the API. It keeps backend probes and metrics private.
4. Install an ingress controller that supports WebSockets, a matching TLS Secret and metrics-server. Configure `ingress.className`, `ingress.host`, `ingress.tlsSecret`, `kafkaBrokers`, `actionOrigin`, `llmUrl`, and `llmModel` in the environment values. Use an HTTPS action receiver that persists the worker's idempotency key atomically with the effect. The chart disables fixtures and mock inference. Real requests can incur provider charges.
5. Provision an existing Secret named `flowforge-runtime` or change `secret.name`. Required keys are `DATABASE_URL`, `REDIS_URL`, `ADMIN_TOKEN`, `WEBHOOK_SECRET` and `LLM_KEY`. Use independent high-entropy tokens. Only the API receives the administrative and webhook secrets. Only the worker receives the model key. The web pod receives no secret. Restart affected deployments after external Secret rotation. The optional `secret.create` path retains values in Helm release history.
6. For backlog scaling, supply a namespace-scoped external metrics adapter exposing the total committed-offset lag for consumer group `flow-workers` on `flow.tasks`. Set `autoscaling.lag.enabled=true` and configure `autoscaling.lag.metric`. The live per-worker gauge records observed delivery lag and can go stale when workers stall. Use broker data for scaling. The HPA chooses the larger recommendation from CPU and external lag, with a five-minute scale-down stabilization window.

Run only after configuring the intended cluster and a private values file. Keep credentials out of source control.

```sh
: "${FLOW_VALUES:?set FLOW_VALUES to the path to the environment values file}"
helm upgrade --install flowforge infra/k8s --namespace flowforge \
  --values "$FLOW_VALUES" --atomic --timeout 8m
kubectl -n flowforge get deployments,services,hpa,ingress
```

