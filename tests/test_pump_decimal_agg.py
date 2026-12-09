"""Unit tests for pump_decimal_agg canonical Decimal reduction invariance."""

from __future__ import annotations

import random
import unittest
from decimal import Decimal

from spin_pump_reduce.melt_scale_guard import MeltScaleGuard
from spin_pump_reduce.pump_decimal_agg import PumpDecimalAggregator, ReductionVersionConflictError
from spin_pump_reduce.spin_version_store import SpinVersionStore
from spin_pump_reduce.spinneret_intake import PumpProbeReading


class TestPumpDecimalAgg(unittest.TestCase):
    def _sample_rows(self) -> list[PumpProbeReading]:
        return [
            PumpProbeReading(f"S{i}", "B1", f"P0{(i % 2) + 1}", 60, i, 4.0 + i * 0.01, 18.5 + i * 0.17, 285.0, 0.64, shard_id=f"sh-{i % 3}")
            for i in range(18)
        ]

    def test_permutation_and_chunk_split_produce_exact_same_digest(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            rows = self._sample_rows()
            guarded_full = guard.guard_batch(rows, "b-eq", rule=rule).samples
            res_full = agg.reduce_samples(guarded_full, "b-eq", rule.version)

            shuffled = list(guarded_full)
            random.Random(99).shuffle(shuffled)
            chunks = [agg.reduce_samples(shuffled[i : i + 3], "b-eq", rule.version) for i in range(0, len(shuffled), 3)]
            res_merged = agg.merge_results(chunks, batch_id="b-eq")

            self.assertEqual(res_full.canonical_digest, res_merged.canonical_digest)
            self.assertEqual(res_full.global_sum_scaled_dp, res_merged.global_sum_scaled_dp)
            self.assertEqual(res_full.global_variance_scaled_dp, res_merged.global_variance_scaled_dp)
        finally:
            store.close()

    def test_large_offset_cancellation_has_zero_drift(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            rows = [
                PumpProbeReading("A1", "B1", "P01", 60, 0, 1000000.0, 1000014.5005, 285.0, 0.64),
                PumpProbeReading("A2", "B1", "P01", 60, 1, 1000000.0, 1000014.5015, 285.0, 0.64),
                PumpProbeReading("A3", "B1", "P01", 60, 2, 1000000.0, 1000014.5025, 285.0, 0.64),
            ]
            guarded = guard.guard_batch(rows, "b-cat", rule=rule).samples
            res = agg.reduce_samples(guarded, "b-cat", rule.version)
            self.assertEqual(res.global_sum_centered_dp, Decimal("0.004500000000000"))
        finally:
            store.close()

    def test_empty_and_padding_only_channel_variance_safe(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            rows = [PumpProbeReading("PAD", "B1", "P01", 60, 0, 4.0, 99.0, 285.0, 0.64, is_padding=True)]
            guarded = guard.guard_batch(rows, "b-empty", rule=rule).samples
            res = agg.reduce_samples(guarded, "b-empty", rule.version)
            self.assertEqual(res.total_valid_count, 0)
            self.assertEqual(res.total_padding_count, 1)
            self.assertEqual(res.global_mean_scaled_dp, Decimal("0"))
            self.assertEqual(res.global_variance_scaled_dp, Decimal("0"))
        finally:
            store.close()

    def test_merge_rejects_mismatched_rule_versions(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator()
            r1 = agg.reduce_samples(
                guard.guard_batch([PumpProbeReading("S1", "B1", "P01", 60, 0, 4.0, 19.0, 285.0, 0.64)], "b1", rule=v1).samples,
                "b1",
                v1.version,
            )
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "3.0"}, "v2")
            r2 = agg.reduce_samples(
                guard.guard_batch([PumpProbeReading("S2", "B1", "P01", 60, 1, 4.0, 19.0, 285.0, 0.64)], "b1", rule=v2).samples,
                "b1",
                v2.version,
            )
            with self.assertRaises(ReductionVersionConflictError):
                agg.merge_results([r1, r2])
        finally:
            store.close()

    def test_shard_split_and_merge_preserves_per_slot_moments(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
            guard = MeltScaleGuard(store)
            agg = PumpDecimalAggregator(store)
            rows = self._sample_rows()
            guarded = guard.guard_batch(rows, "b-sh", rule=rule).samples
            direct = agg.reduce_samples(guarded, "b-sh", rule.version)
            by_shard = {}
            for s in guarded:
                by_shard.setdefault(s.shard_id, []).append(s)
            merged = agg.merge_results(
                [agg.reduce_samples(items, "b-sh", rule.version) for items in by_shard.values()],
                batch_id="b-sh",
            )
            self.assertEqual(direct.channels, merged.channels)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
