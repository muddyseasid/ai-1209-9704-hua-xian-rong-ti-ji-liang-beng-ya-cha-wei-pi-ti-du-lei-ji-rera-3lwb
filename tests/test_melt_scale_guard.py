"""Unit tests for melt_scale_guard scaling, sentinel isolation, and zero-masking."""

from __future__ import annotations

import unittest
from decimal import Decimal

from spin_pump_reduce.melt_scale_guard import MeltScaleGuard, RuleVersionMismatchError
from spin_pump_reduce.spin_version_store import SpinVersionStore
from spin_pump_reduce.spinneret_intake import PumpProbeReading


class TestMeltScaleGuard(unittest.TestCase):
    def test_padding_slots_receive_exact_zero_weight_and_contribution(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            guard = MeltScaleGuard(store)
            rows = [
                PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 21.0, 285.0, 0.64, is_padding=False),
                PumpProbeReading("PAD", "B1", "P01", 60, 1, 0.0, 999.0, 285.0, 0.64, is_padding=True),
            ]
            out = guard.guard_batch(rows, batch_id="g-pad")
            self.assertEqual(out.stats.valid_count, 1)
            self.assertEqual(out.stats.padding_zeroed_count, 1)
            pad = out.samples[1]
            self.assertFalse(pad.valid)
            self.assertEqual(pad.effective_weight, Decimal("0"))
            self.assertEqual(pad.scaled_dp, Decimal("0"))
        finally:
            store.close()

    def test_invalid_probe_sentinels_are_isolated_before_scaling(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            guard = MeltScaleGuard(store)
            rows = [
                PumpProbeReading("OK1", "B1", "P01", 60, 0, 4.0, 18.5, 285.0, 0.64),
                PumpProbeReading("NAN1", "B1", "P01", 60, 1, 4.0, float("nan"), 285.0, 0.64),
                PumpProbeReading("CODE1", "B1", "P01", 60, 2, -999.0, 18.5, 285.0, 0.64),
                PumpProbeReading("STAT1", "B1", "P01", 60, 3, 4.0, 18.5, 285.0, 0.64, probe_status="FAULT"),
            ]
            out = guard.guard_batch(rows, batch_id="g-sent")
            self.assertEqual(out.stats.valid_count, 1)
            self.assertEqual(out.stats.sentinel_isolated_count, 3)
            self.assertTrue(all(s.effective_weight == Decimal("0") for s in out.samples[1:]))
        finally:
            store.close()

    def test_zero_scale_guard_prevents_division_by_zero(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "0", "min_scale_guard": "0.005"}, "zero scale")
            guard = MeltScaleGuard(store)
            rows = [PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 19.0, 285.0, 0.64)]
            out = guard.guard_batch(rows, batch_id="g-zero", rule_version=v2.version)
            self.assertTrue(out.stats.zero_scale_guard_applied)
            self.assertEqual(out.samples[0].scaled_dp, Decimal("100.000000000000000000"))
        finally:
            store.close()

    def test_large_baseline_offset_preserves_small_delta(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            guard = MeltScaleGuard(store)
            r1 = PumpProbeReading("S1", "B1", "P01", 60, 0, 10000.0, 10014.501, 285.0, 0.64)
            r2 = PumpProbeReading("S2", "B1", "P01", 60, 1, 10000.0, 10014.500, 285.0, 0.64)
            out = guard.guard_batch([r1, r2], batch_id="g-off")
            self.assertEqual(out.samples[0].centered_dp_mpa - out.samples[1].centered_dp_mpa, Decimal("0.001"))
        finally:
            store.close()

    def test_stale_rule_version_is_rejected(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            store.publish_rule_version(1, {"dp_scale_mpa": "3.0"}, "v2")
            guard = MeltScaleGuard(store)
            rows = [PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 19.0, 285.0, 0.64)]
            with self.assertRaises(RuleVersionMismatchError):
                guard.guard_batch(rows, batch_id="g-stale", rule_version=1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
