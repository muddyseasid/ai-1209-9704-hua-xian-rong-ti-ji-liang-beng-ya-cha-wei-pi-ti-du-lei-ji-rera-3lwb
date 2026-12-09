"""Unit tests for spinneret_intake batch ingestion, slicing, and window guarding."""

from __future__ import annotations

import unittest

from spin_pump_reduce.spinneret_intake import (
    IntakeValidationError,
    PumpProbeReading,
    SpinneretIntakeService,
)


class TestSpinneretIntake(unittest.TestCase):
    def test_micro_batch_slicing_and_padding_counts(self) -> None:
        svc = SpinneretIntakeService(window_span_sec=60)
        rows = [
            {
                "sample_id": f"S{i}",
                "beam_id": "BEAM-1",
                "pump_slot": f"P0{(i % 3) + 1}",
                "window_epoch": 600 + i,
                "inlet_mpa": 4.0,
                "outlet_mpa": 18.5 + i * 0.1,
                "is_padding": (i % 4 == 3),
            }
            for i in range(10)
        ]
        manifest = svc.ingest_readings(rows, batch_id="intake-01", micro_batch_size=4)
        self.assertEqual(manifest.accepted_count, 10)
        self.assertEqual(manifest.padding_count, 2)
        self.assertEqual(len(manifest.slices), 3)
        self.assertEqual([len(s.readings) for s in manifest.slices], [4, 4, 2])

    def test_future_window_epoch_is_deferred_by_watermark(self) -> None:
        svc = SpinneretIntakeService(window_span_sec=60)
        rows = [
            PumpProbeReading("S1", "B1", "P01", 120, 0, 4.0, 18.0, 285.0, 0.64),
            PumpProbeReading("S2", "B1", "P02", 180, 1, 4.0, 19.0, 285.0, 0.64),
            PumpProbeReading("S3", "B1", "P03", 240, 2, 4.0, 50.0, 285.0, 0.64),
        ]
        manifest = svc.ingest_readings(rows, batch_id="intake-02", current_watermark_epoch=180)
        self.assertEqual(manifest.accepted_count, 2)
        self.assertEqual(manifest.deferred_future_count, 1)
        self.assertEqual(manifest.deferred_rejections[0].sample_id, "S3")

    def test_payload_digest_is_permutation_invariant(self) -> None:
        svc = SpinneretIntakeService()
        rows_a = [
            PumpProbeReading("S1", "B1", "P01", 60, 0, 4.1, 18.2, 285.0, 0.64),
            PumpProbeReading("S2", "B1", "P02", 60, 1, 4.2, 19.4, 286.0, 0.65),
        ]
        rows_b = list(reversed(rows_a))
        d_a = svc.ingest_readings(rows_a, batch_id="b1", micro_batch_size=1).payload_digest
        d_b = svc.ingest_readings(rows_b, batch_id="b1", micro_batch_size=2).payload_digest
        self.assertEqual(d_a, d_b)

    def test_shard_partitioning_groups_deterministically(self) -> None:
        svc = SpinneretIntakeService()
        rows = [
            PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 18.0, 285.0, 0.64, shard_id="sh-b"),
            PumpProbeReading("S2", "B1", "P02", 60, 1, 4.0, 18.5, 285.0, 0.64, shard_id="sh-a"),
            PumpProbeReading("S3", "B1", "P03", 60, 2, 4.0, 19.0, 285.0, 0.64, shard_id="sh-b"),
        ]
        parts = svc.partition_by_shard(rows)
        self.assertEqual(list(parts.keys()), ["sh-a", "sh-b"])
        self.assertEqual(len(parts["sh-b"]), 2)

    def test_invalid_inputs_raise_validation_error(self) -> None:
        svc = SpinneretIntakeService()
        with self.assertRaises(IntakeValidationError):
            svc.ingest_readings([], batch_id="   ")
        with self.assertRaises(IntakeValidationError):
            svc.ingest_readings([], batch_id="b1", micro_batch_size=0)
        with self.assertRaises(IntakeValidationError):
            svc.ingest_readings([{"sample_id": "", "beam_id": "B1", "pump_slot": "P1", "window_epoch": 1, "inlet_mpa": 1, "outlet_mpa": 2}], batch_id="b1")


if __name__ == "__main__":
    unittest.main()
