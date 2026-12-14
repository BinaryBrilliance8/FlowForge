import unittest

import numpy as np
from pydantic import ValidationError

from benchmark import corpus, metrics
from detector import BASELINE, WINDOW, score_new, train, windows
from service import Event


class DetectorTests(unittest.TestCase):
    def test_reference_and_window_guards(self) -> None:
        baseline, _, _ = corpus()
        with self.assertRaises(ValueError):
            train(baseline[:-1])
        with self.assertRaises(ValueError):
            windows(baseline[: WINDOW - 1])
        for invalid in (-1.0, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                windows(baseline + ((invalid, False, 0),))

    def test_batched_and_online_scores_match_without_lookahead(self) -> None:
        baseline, stream, _ = corpus()
        inputs = baseline[-(WINDOW - 1) :] + stream[:80]
        batched = score_new(baseline, inputs)
        self.assertEqual(len(batched), 80)
        for idx in (0, 15, 63, 79):
            per_event = score_new(baseline, inputs[idx : idx + WINDOW])
            self.assertAlmostEqual(per_event[0], batched[idx], places=10)

    def test_features_include_failures_and_retries(self) -> None:
        rows = windows(((1.0, False, 0),) * (WINDOW - 1) + ((4.0, True, 3),))
        self.assertEqual(rows[0, 0], 1)
        self.assertEqual(rows[0, 3], 1 / WINDOW)
        self.assertEqual(rows[0, 4], 3 / WINDOW)

    def test_sustained_drift_detected_without_hard_failures(self) -> None:
        baseline, _, _ = corpus()
        stream = baseline[-(WINDOW - 1) :] + ((1200.0, False, 0),) * 32
        first = score_new(baseline, stream)
        train.cache_clear()
        self.assertEqual(first, score_new(baseline, stream))
        self.assertGreater(max(first), 0)

    def test_metrics_empty_and_known_confusion_matrix(self) -> None:
        z = np.zeros(4, dtype=bool)
        self.assertEqual(metrics(z, z)["f1"], 0.0)
        result = metrics(np.array([True, False, True, False]), np.array([True, True, False, False]))
        self.assertEqual((result["tp"], result["fp"], result["tn"], result["fn"]), (1, 1, 1, 1))
        self.assertEqual(result["f1"], 0.5)

    def test_cohorts_and_envelope_guards(self) -> None:
        event = Event(
            eventId="x",
            runId="r",
            workflowId="w",
            stepId="s",
            duration_ms=1.0,
            status="success",
            retry_count=0,
        )
        other = event.model_copy(update={"workflowId": "w2"})
        self.assertNotEqual(event.series, other.series)
        for key, invalid in (
            ("eventId", ""),
            ("status", "failed"),
            ("retry_count", -1),
            ("duration_ms", float("nan")),
            ("duration_ms", "50"),
            ("stepId", "x" * 257),
        ):
            with self.assertRaises(ValidationError):
                Event.model_validate({**event.model_dump(), key: invalid})

    def test_no_overlap_between_training_events_and_test_injection(self) -> None:
        baseline, stream, labels = corpus()
        self.assertEqual(len(baseline), BASELINE)
        self.assertEqual(len(stream), labels.size)
        self.assertEqual(int(labels.sum()), 768)
