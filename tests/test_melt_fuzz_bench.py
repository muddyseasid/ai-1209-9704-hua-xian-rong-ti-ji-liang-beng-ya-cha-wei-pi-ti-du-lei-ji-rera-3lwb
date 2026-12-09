"""Unit tests for melt_fuzz_bench 5-way equivalence verifier and linear bench."""

from __future__ import annotations

import unittest
from decimal import Decimal

from spin_pump_reduce.melt_fuzz_bench import MeltFuzzBenchRunner


class TestMeltFuzzBench(unittest.TestCase):
    def test_five_way_equivalence_passes_with_zero_drift(self) -> None:
        runner = MeltFuzzBenchRunner()
        report = runner.verify_five_way_equivalence(micro_batch_size=5, seed=42)
        self.assertTrue(report.all_equal)
        self.assertEqual(report.max_sum_diff, Decimal("0"))
        self.assertEqual(report.max_weight_diff, Decimal("0"))
        self.assertTrue(report.verdicts_match)
        self.assertEqual(len(set(report.canonical_digests.values())), 1)

    def test_fault_replay_passes_all_six_scenarios(self) -> None:
        runner = MeltFuzzBenchRunner()
        summary = runner.run_fault_replay(seed=17)
        self.assertTrue(summary.all_passed)
        self.assertEqual(len(summary.scenarios), 6)
        self.assertTrue(all(s.passed for s in summary.scenarios))

    def test_synthetic_generator_includes_padding_and_sentinels(self) -> None:
        runner = MeltFuzzBenchRunner()
        rows = runner.generate_synthetic_readings(40, seed=7, include_padding=True, include_sentinels=True)
        self.assertEqual(len(rows), 40)
        self.assertTrue(any(r.is_padding for r in rows))
        self.assertTrue(any(r.probe_status != "OK" or r.inlet_mpa == -999.0 for r in rows))

    def test_linear_benchmark_reports_throughput_and_tracemalloc_peak(self) -> None:
        runner = MeltFuzzBenchRunner()
        res = runner.run_linear_benchmark(items=60, batch_size=15)
        self.assertEqual(res.items, 60)
        self.assertEqual(res.batches, 4)
        self.assertGreater(res.throughput_items_per_sec, 0.0)
        self.assertGreater(res.peak_memory_kib, 0.0)
        self.assertGreater(res.scaling_ratio_2n_over_n, 0.0)

    def test_large_offset_equivalence_holds_across_permutations(self) -> None:
        runner = MeltFuzzBenchRunner()
        rows = runner.generate_synthetic_readings(
            24, seed=19, include_padding=False, include_sentinels=False, baseline_offset=50000.0
        )
        eq = runner.verify_five_way_equivalence(readings=rows, micro_batch_size=3, seed=19)
        self.assertTrue(eq.all_equal)


if __name__ == "__main__":
    unittest.main()
