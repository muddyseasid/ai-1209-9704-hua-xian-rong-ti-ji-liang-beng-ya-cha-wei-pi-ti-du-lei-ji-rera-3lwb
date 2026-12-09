"""Unit tests for denier_grad_sched micro-batch accumulation, clipping, and rollback."""

from __future__ import annotations

import unittest
from decimal import Decimal

from spin_pump_reduce.denier_grad_sched import (
    DecayWeightVector,
    DenierGradScheduler,
    GradientScheduleError,
)
from spin_pump_reduce.melt_scale_guard import MeltScaleGuard
from spin_pump_reduce.pump_decimal_agg import PumpDecimalAggregator
from spin_pump_reduce.spin_version_store import SpinVersionStore
from spin_pump_reduce.spinneret_intake import PumpProbeReading


class TestDenierGradSched(unittest.TestCase):
    def _make_rows(self) -> list[PumpProbeReading]:
        return [
            PumpProbeReading(f"G{i}", "B1", f"P0{(i % 2) + 1}", 60, i, 4.0, 21.0 + i * 0.4, 285.0, 0.64)
            for i in range(8)
        ]

    def test_micro_batch_accumulation_matches_full_batch_weights(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            guarded = guard.guard_batch(self._make_rows(), "b-grad", rule=rule).samples

            sched_full = DenierGradScheduler(store)
            sched_full.accumulate_micro_batch(agg.reduce_samples(guarded, "b-grad", rule.version), rule=rule)
            rec_full = sched_full.finalize_step("b-grad", rule.version, rule=rule)

            sched_micro = DenierGradScheduler(store)
            for idx in range(0, len(guarded), 2):
                part = agg.reduce_samples(guarded[idx : idx + 2], "b-grad", rule.version)
                sched_micro.accumulate_micro_batch(part, rule=rule)
            rec_micro = sched_micro.finalize_step("b-grad", rule.version, rule=rule)

            self.assertEqual(rec_full.weights_after.to_json(), rec_micro.weights_after.to_json())
            self.assertEqual(rec_full.clipped_grad_norm, rec_micro.clipped_grad_norm)
        finally:
            store.close()

    def test_gradient_clipping_caps_norm_at_rule_limit(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.publish_rule_version(1, {"clip_norm": "0.500", "dp_scale_mpa": "0.250"}, "tight clip")
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            sched = DenierGradScheduler(store)
            rows = [PumpProbeReading("BIG1", "B1", "P01", 60, 0, 4.0, 35.0, 285.0, 0.64)]
            red = agg.reduce_samples(guard.guard_batch(rows, "b-clip", rule=rule).samples, "b-clip", rule.version)
            sched.accumulate_micro_batch(red, rule=rule)
            receipt = sched.finalize_step("b-clip", rule.version, rule=rule)
            self.assertTrue(receipt.was_clipped)
            self.assertEqual(receipt.clipped_grad_norm, Decimal("0.500000000000"))
        finally:
            store.close()

    def test_version_switch_clears_stale_accumulator(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            sched = DenierGradScheduler(store)
            red = agg.reduce_samples(
                guard.guard_batch(self._make_rows()[:2], "b-sw", rule=v1).samples, "b-sw", v1.version
            )
            sched.accumulate_micro_batch(red, rule=v1)
            self.assertEqual(sched.buffer_state().micro_batches_accumulated, 1)

            store.publish_rule_version(1, {"base_lr": "0.02"}, "v2")
            sched.sync_with_store()
            self.assertEqual(sched.buffer_state().micro_batches_accumulated, 0)
            with self.assertRaises(GradientScheduleError):
                sched.finalize_step("b-sw", 1)
        finally:
            store.close()

    def test_zero_valid_weight_batch_keeps_weights_unchanged(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            sched = DenierGradScheduler(store)
            pad_only = [PumpProbeReading("P1", "B1", "P01", 60, 0, 4.0, 99.0, 285.0, 0.64, is_padding=True)]
            red = agg.reduce_samples(guard.guard_batch(pad_only, "b-pad", rule=v1).samples, "b-pad", v1.version)
            sched.accumulate_micro_batch(red, rule=v1)
            receipt = sched.finalize_step("b-pad", v1.version, rule=v1)
            self.assertEqual(receipt.weights_before, receipt.weights_after)
            self.assertEqual(receipt.raw_grad_norm, Decimal("0.000000000000"))
        finally:
            store.close()

    def test_learning_rate_decays_with_step_index_and_restores_json(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            sched = DenierGradScheduler(store)
            lr0 = sched.effective_learning_rate(v1, 0)
            lr10 = sched.effective_learning_rate(v1, 10)
            self.assertGreater(lr0, lr10)
            vec = DecayWeightVector(base_dp_bias=Decimal("0.125000000000"), slot_decay_weights={"P01": Decimal("1.050000000000")})
            sched.restore_checkpoint_state(vec.to_json(), 7)
            self.assertEqual(sched.step_index, 7)
            self.assertEqual(sched.weights.slot_decay_weights["P01"], Decimal("1.050000000000"))
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
