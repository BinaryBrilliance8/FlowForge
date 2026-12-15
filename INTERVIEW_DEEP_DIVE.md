# FlowForge interview drill

For each case, trace the first durable write, the next possible crash, and the component responsible for recovery. The line references point to the accompanying source tree.

### 1. Sixteen valid webhook copies arrive together. What serializes them?

The signature binds timestamp, workflow, key and exact bytes. Two valid requests can still race. The unique workflow/key pair serializes inserts. The losing transaction reads the stored digest and returns the original run ID for identical bytes or 409 for changed bytes. A semantically identical body with reordered fields can conflict. An intentional rerun requires a fresh key.

Read [HMAC verification](apps/api/src/domain.ts#L64-L85), [admission](apps/api/src/repository.ts#L74-L123) and [simultaneous submissions](tests/live.mjs#L20-L45).

### 2. Kafka accepted the batch. The relay died before PostgreSQL recorded publication. Is work lost?

The database transaction rolls back, leaving due rows available to the next relay. Duplicate Kafka records are possible. A worker claims only a due pending row, so concurrent copies compete for one transition. Reversing mark and publish would introduce a loss window. Retention expiry after publication remains a separate risk.

Read [relay transaction](apps/api/src/relay.ts#L48-L82) and [conditional claim](apps/worker/src/repository.ts#L26-L42). A useful extension would interrupt the relay between Kafka acknowledgement and database commit. The existing SIGKILL harness targets the worker.

### 3. A paused worker resumes after a replacement claims the task. Why check expiry as well as the token?

The token prevents an old owner from writing after reassignment. The deadline prevents an expired owner from renewing or finishing in the interval before the reaper runs. The database clock resolves authority. A failed renewal cancels local I/O, and the fenced update remains the final decision. Kafka group membership alone cannot authorize a database write.

Read [renewal](apps/worker/src/runner.ts#L57-L100), [fencing](apps/worker/src/repository.ts#L44-L94) and [expiry recovery](apps/api/src/relay.ts#L83-L98). The [database test](apps/worker/test/leases.mjs#L25-L50) exercises both stale-owner windows and forces a unique violation after the parent update to check rollback.

### 4. The receiver committed before the worker died. Can the job execute twice?

Yes. The same task can make multiple calls. A cooperating receiver records one effect for the stable task ID while retaining separate delivery records. The test waits for a committed effect under an active lease, confirms exit 137 and the original lease, restarts the worker and requires actual redelivery. It groups effects by run so changing the retry key would be detectable. A generic external service can still duplicate a charge.

Read [receiver](apps/api/src/repository.ts#L141-L158), [crash window](chaos/kill_worker.mjs#L120-L164) and [business-level audit](chaos/kill_worker.mjs#L208-L248).

### 5. A poison task retries forever, or two operators click replay. What stops it?

Each claim increments attempts. Failure schedules a delayed row with bounded jitter. Exhaustion closes the run, records a replayable task and emits a DLQ event in the same transaction. Replay requires both failed state and a DLQ row. One update wins, consumes that row and reuses the task ID. Replay resets attempts, so operators still need access control and an audit trail for repeated manual retries.

Read [retry formula](apps/worker/src/policy.ts#L74-L78), [terminal transaction](apps/worker/src/repository.ts#L93-L155), [replay guard](apps/api/src/repository.ts#L124-L140) and [flaky receiver proof](chaos/kill_worker.mjs#L165-L187).

### 6. A model returns a forged successor or an HTTP server redirects the worker. Can either change the workflow?

Only the approved boolean selects an edge from the stored definition. Strict output validation rejects extra keys. The action path is constrained to segments on a configured origin. Fetch uses manual redirect handling and rejects non-success statuses. The response reader bounds decoded payload bytes. Operators should dedicate that origin to approved action handlers because a valid relative path can still reach sensitive routes on it.

Read [forward edges](apps/api/src/domain.ts#L25-L52), [branch selection](apps/worker/src/policy.ts#L38-L72) and [action transport](apps/worker/src/actions.ts#L37-L148).

### 7. A Kafka offset commit and a Redis broadcast both fail. How does the detector recover?

The detector groups observations by workflow and step, serializes each series in PostgreSQL and deduplicates event IDs. Replayed events do not extend the window twice. Alert creation shares the sample transaction. A lost broadcast may delay visibility until the inspector refetches. The detector scores arrival order, so out-of-order events can change which trailing window first alerts.

Read [series transaction](apps/anomaly-engine/service.py#L60-L127), [offset commits](apps/anomaly-engine/service.py#L130-L166) and [client recovery](apps/web/lib/live.ts#L88-L125). Compare the forest against the window-median baseline in [the evaluation](apps/anomaly-engine/benchmark.py#L43-L88). One synthetic drift distribution cannot establish a general ML advantage.

### 8. Workers are idle by CPU and the queue grows. Why might scaling still fail?

External I/O can occupy a partition while consuming little CPU. A consumer's observed watermark can go stale during a stall. A broker-backed lag adapter can trigger the second HPA metric, but increasing replicas beyond the available partitions adds idle members. Check receiver saturation, partition skew and database pool occupancy before adding consumers. On scale-down the worker stops accepting batch entries, drains and disconnects. If shutdown exceeds its deadline, lease recovery handles unfinished tasks.

Read [drain and batch loop](apps/worker/src/main.ts#L95-L156), [HPA policy](infra/k8s/templates/hpa.yaml#L1-L40) and [chart checks](infra/k8s/verify.sh#L1-L29). Manifest validation checks structure. Live autoscaler behavior requires a cluster and metric source.
