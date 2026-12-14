# Anomaly scoring

Use Python 3.14 from this directory. No broker, credentials or remote inference is needed for the benchmark.

```sh
python3.14 -m venv .venv
. .venv/bin/activate
python -m pip install --only-binary=:all: -r requirements.txt
python -m unittest -v
python benchmark.py
```

## What the detector measures

The API creates a single partition for `flow.telemetry`. The consumer treats arrival order as processing order. A sequence is identified by the pair of workflow ID and step ID. Window boundaries count events instead of elapsed seconds, so sparse steps take longer to warm up.

The first 192 unique arrivals per sequence form an immutable reference. Each trailing window of 16 contributes five features. The detector uses median and p95 duration, standard deviation of log-transformed duration, failure fraction and mean retry count. A standard scaler and 64-tree Isolation Forest fit only on reference windows. The contamination setting is 5%. Scores above zero indicate unusual behavior in either direction, including speedups. A constant or contaminated reference can miss genuine drift. A new workflow ID starts with an empty reference.

The consumer serializes inserts and scoring for a sequence using a PostgreSQL transaction and advisory lock. Unique event IDs remove replays before scoring. The scoring thread receives the last 15 preceding samples plus fresh arrivals. A deterministic, process-local cache bounds the number of fitted reference models at 32. It can be rebuilt from SQL after restart. Only one alert per sequence per minute is persisted. SQL commits precede Redis notification and Kafka acknowledgement. A crash after SQL commit can lose the live notification, but reloading the inspector recovers the stored alert. Invalid envelopes increment the invalid counter and are skipped. Long-lived installations need a retention policy preserving reference rows, the live tail, alert joins and deduplication keys for the full Kafka replay horizon.

## Scoring protocol

Ten independent seeds (42 through 51) generate lognormal latency centered on 100 ms with log standard deviation 0.21. Each trial has 192 clean training samples and 4,096 held-out arrivals. Every 256 arrivals, starting at offset 192, a 48-event interval receives a 1.22×, 1.55× or 1.9× increase. No hard failures or retries are injected. All methods classify the current event using only earlier and current data. A window lingering after an injected episode incurs false positives. Precision, recall and F1 use pooled counts across all trials before notification cooldown.

The static baseline tests each event against the training p95. The median ablation tests each trailing median against the p95 of training medians. The benchmark compares these with exactly the same forest and feature code as live scoring. On this workload, the median ablation wins F1. The forest increases recall relative to the raw-event p95 and emits more false alarms. Synthetic results establish a regression check only. Real thresholds need a separate labeled dataset including hard errors, retries, seasonality and benign speedups.

From the repository root, run the following only on a disposable Compose stack. The script injects 224 distinct telemetry events, repeats the sequence, and appends a sentinel to the same Kafka partition. It checks the SQL sample count, one durable anomaly alert and its matching Redis notification.

```sh
docker compose exec -T -e FLOW_SMOKE=1 anomaly-engine python smoke.py
```

