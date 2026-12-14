"""Held-out synthetic drift replay. Run from this directory with python benchmark.py."""

from __future__ import annotations

import json
from typing import TypedDict

import numpy as np
import numpy.typing as npt
import sklearn

from detector import BASELINE, SEED, WINDOW, Sample, score_new, train, windows

Mask = npt.NDArray[np.bool_]


class Metrics(TypedDict):
    precision: float
    recall: float
    f1: float
    tp: int
    fp: int
    fn: int
    tn: int


def metrics(target: Mask, predictions: Mask) -> Metrics:
    if target.shape != predictions.shape:
        raise ValueError("prediction count mismatch")
    tp = int((target & predictions).sum())
    fp = int((~target & predictions).sum())
    fn = int((target & ~predictions).sum())
    tn = int((~target & ~predictions).sum())
    return Metrics(
        precision=round(tp / max(tp + fp, 1), 6),
        recall=round(tp / max(tp + fn, 1), 6),
        f1=round(2 * tp / max(2 * tp + fp + fn, 1), 6),
        tp=tp,
        fp=fp,
        fn=fn,
        tn=tn,
    )


def corpus(seed: int = SEED) -> tuple[tuple[Sample, ...], tuple[Sample, ...], Mask]:
    # Deliberately silent failures. The only injected signal is elapsed time.
    rng = np.random.default_rng(seed)
    elapsed = rng.lognormal(np.log(100), 0.21, size=BASELINE + 4096)
    labels = np.zeros(4096, dtype=bool)
    for n, start in enumerate(range(192, 4096, 256)):
        stop = start + 48
        elapsed[BASELINE + start : BASELINE + stop] *= (1.22, 1.55, 1.9)[n % 3]
        labels[start:stop] = True
    samples = tuple((float(x), False, 0) for x in elapsed)
    return samples[:BASELINE], samples[BASELINE:], labels


def replay(seed: int) -> tuple[Mask, Mask, Mask, Mask]:
    baseline, stream, target = corpus(seed)
    # Include only the already-observed reference tail to score the first event.
    online = baseline[-(WINDOW - 1) :] + stream
    model = train(baseline)
    predictions = np.asarray(score_new(baseline, online)) > 0
    return (
        target,
        np.asarray([s[0] for s in stream]) > model.event_limit,
        windows(online)[:, 0] > model.median_limit,
        predictions,
    )


def benchmark() -> dict[str, object]:
    seeds = list(range(SEED, SEED + 10))
    trials = [replay(seed) for seed in seeds]
    target, static, median, forest = (np.concatenate(items) for items in zip(*trials, strict=True))
    return {
        "seeds": seeds,
        "numpy": np.__version__,
        "sklearn": sklearn.__version__,
        "source": "synthetic latency drift, no hard errors",
        "unit": "event at the right edge of each causal window, before alert cooldown",
        "baseline_events_per_seed": BASELINE,
        "test_events": len(target),
        "positive_events": int(target.sum()),
        "window_size": WINDOW,
        "static_p95": metrics(target, static),
        "window_median_p95": metrics(target, median),
        "isolation_forest": metrics(target, forest),
    }


if __name__ == "__main__":
    print(json.dumps(benchmark(), indent=2, sort_keys=True, allow_nan=False))
