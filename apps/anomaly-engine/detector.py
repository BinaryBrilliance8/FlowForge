"""Shared online/offline detector. No test labels enter these features."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache

import numpy as np
import numpy.typing as npt
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

WINDOW = 16
BASELINE = 192
SEED = 42
Sample = tuple[float, bool, int]
Matrix = npt.NDArray[np.float64]


def windows(samples: tuple[Sample, ...]) -> Matrix:
    """One row per trailing window. The i-th row ends at event i + WINDOW - 1."""
    if len(samples) < WINDOW:
        raise ValueError("incomplete telemetry window")
    values = np.asarray(samples, dtype=np.float64)
    if not np.isfinite(values).all() or (values < 0).any():
        raise ValueError("invalid telemetry")
    views = np.lib.stride_tricks.sliding_window_view(values, WINDOW, axis=0)
    elapsed = views[:, 0, :]
    return np.column_stack(
        (
            np.median(elapsed, axis=1),
            np.percentile(elapsed, 95, axis=1),
            np.std(np.log1p(elapsed), axis=1),
            views[:, 1, :].mean(axis=1),
            views[:, 2, :].mean(axis=1),
        )
    )


@dataclass(frozen=True)
class Detector:
    event_limit: float
    median_limit: float
    scaler: StandardScaler
    forest: IsolationForest

    def score(self, features: Matrix) -> Matrix:
        # sklearn's positive decisions mean normal. Use positive for an alert.
        return np.asarray(
            -self.forest.decision_function(self.scaler.transform(features)), dtype=np.float64
        )


@lru_cache(maxsize=32)
def train(baseline: tuple[Sample, ...]) -> Detector:
    """Freeze an initial reference. Training on later samples would absorb drift."""
    if len(baseline) != BASELINE:
        raise ValueError("baseline length mismatch")
    features = windows(baseline)
    scaler = StandardScaler()
    model = IsolationForest(n_estimators=64, contamination=0.05, random_state=SEED, n_jobs=1)
    model.fit(scaler.fit_transform(features))
    return Detector(
        event_limit=float(np.percentile([s[0] for s in baseline], 95)),
        median_limit=float(np.percentile(features[:, 0], 95)),
        scaler=scaler,
        forest=model,
    )


def score_new(baseline: tuple[Sample, ...], recent: tuple[Sample, ...]) -> list[float]:
    """Recent spans exactly WINDOW-1 context events plus unscored arrivals."""
    return [float(item) for item in train(baseline).score(windows(recent))]
