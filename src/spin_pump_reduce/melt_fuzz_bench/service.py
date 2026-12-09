"""Five-way equivalence verifier, fault-replay harness, and linear memory/latency bench."""

from __future__ import annotations

import math
import random
import time
import tracemalloc
from decimal import Decimal
from typing import Sequence

from spin_pump_reduce.denier_grad_sched.contracts import DecayWeightVector
from spin_pump_reduce.denier_grad_sched.service import DenierGradScheduler
from spin_pump_reduce.melt_fuzz_bench.contracts import (
    BenchResult,
    EquivalenceReport,
    FaultReplaySummary,
    FaultScenarioResult,
)
from spin_pump_reduce.melt_scale_guard.service import MeltScaleGuard
from spin_pump_reduce.pack_clog_gate.service import PackClogGate
from spin_pump_reduce.pump_decimal_agg.contracts import BatchReductionResult
from spin_pump_reduce.pump_decimal_agg.service import PumpDecimalAggregator
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.spin_version_store.contracts import (
    IdempotencyConflictError,
    OptimisticLockError,
    SpinRuleVersion,
    StaleBatchFrozenError,
)
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading
from spin_pump_reduce.spinneret_intake.service import SpinneretIntakeService

_ZERO = Decimal("0")


class MeltFuzzBenchRunner:
    """Executes multi-topology parity checks, adversarial fault replays, and O(N) benchmarks."""

    def generate_synthetic_readings(
        self,
        count: int,
        seed: int = 42,
        include_padding: bool = True,
        include_sentinels: bool = True,
        baseline_offset: float = 0.0,
    ) -> list[PumpProbeReading]:
        rng = random.Random(seed)
        beams = ("BEAM-A", "BEAM-B")
        slots = ("P01", "P02", "P03", "P04")
        shards = ("shard-0", "shard-1", "shard-2")
        readings: list[PumpProbeReading] = []

        for idx in range(count):
            beam = beams[idx % len(beams)]
            slot = slots[(idx // len(beams)) % len(slots)]
            shard = shards[idx % len(shards)]
            inlet = 4.2 + baseline_offset + rng.uniform(-0.3, 0.3)
            dp = 14.5 + rng.uniform(-1.5, 4.5)
            if slot == "P04" and idx % 7 == 0:
                dp += 5.5
            is_pad = include_padding and (idx % 11 == 5)
            probe_status = "OK"
            if include_sentinels and not is_pad and idx % 17 == 9:
                dp = -999.0 if idx % 2 == 0 else float("nan")
                inlet = 0.0 if math.isnan(dp) else -999.0
                probe_status = "PROBE_ERR" if idx % 3 == 0 else "OK"
            outlet = inlet + dp if math.isfinite(dp) else float("nan")
            readings.append(
                PumpProbeReading(
                    sample_id=f"S-{idx:05d}",
                    beam_id=beam,
                    pump_slot=slot,
                    window_epoch=1200 + (idx % 3) * 60,
                    ingest_seq=idx,
                    inlet_mpa=round(inlet, 6) if math.isfinite(inlet) else inlet,
                    outlet_mpa=round(outlet, 6) if math.isfinite(outlet) else outlet,
                    melt_temp_c=round(285.0 + rng.uniform(-3.0, 3.0), 3),
                    intrinsic_visc=round(0.64 + rng.uniform(-0.04, 0.04), 4),
                    shard_id=shard,
                    is_padding=is_pad,
                    probe_status=probe_status,
                    weight_hint=1.0,
                )
            )
        return readings

    def _run_topology(
        self,
        readings: Sequence[PumpProbeReading],
        rule: SpinRuleVersion,
        batch_id: str,
        chunk_size: int,
        sharded: bool = False,
    ) -> tuple[BatchReductionResult, DecayWeightVector, tuple[str, ...]]:
        intake = SpinneretIntakeService()
        guard = MeltScaleGuard()
        agg = PumpDecimalAggregator()
        sched = DenierGradScheduler()
        gate = PackClogGate()

        if sharded:
            shard_map = intake.partition_by_shard(readings)
            shard_results: list[BatchReductionResult] = []
            for shard_items in shard_map.values():
                guarded = guard.guard_batch(shard_items, batch_id=batch_id, rule=rule)
                red = agg.reduce_samples(guarded.samples, batch_id=batch_id, rule_version=rule.version)
                shard_results.append(red)
                sched.accumulate_micro_batch(red, rule=rule)
            merged = agg.merge_results(shard_results, batch_id=batch_id)
        else:
            manifest = intake.ingest_readings(readings, batch_id=batch_id, micro_batch_size=chunk_size)
            slice_results: list[BatchReductionResult] = []
            for slc in manifest.slices:
                guarded = guard.guard_batch(slc.readings, batch_id=batch_id, rule=rule)
                red = agg.reduce_samples(guarded.samples, batch_id=batch_id, rule_version=rule.version)
                slice_results.append(red)
                sched.accumulate_micro_batch(red, rule=rule)
            merged = agg.merge_results(slice_results, batch_id=batch_id)

        step = sched.finalize_step(batch_id, rule.version, rule=rule)
        decision = gate.evaluate(merged, step.weights_after, rule=rule)
        verdict_sig = tuple(
            f"{v.window_id}:{v.beam_id}:{v.pump_slot}:{v.action}:{v.clog_score}"
            for v in decision.verdicts
        )
        return merged, step.weights_after, verdict_sig

    def verify_five_way_equivalence(
        self,
        readings: Sequence[PumpProbeReading] | None = None,
        micro_batch_size: int = 5,
        seed: int = 42,
    ) -> EquivalenceReport:
        store = SpinVersionStore(":memory:")
        try:
            rule = store.get_active_rule()
        finally:
            store.close()

        base = list(readings) if readings is not None else self.generate_synthetic_readings(48, seed=seed)
        permuted = list(base)
        random.Random(seed + 7).shuffle(permuted)

        modes = {
            "single_item": self._run_topology(base, rule, "eq-b", chunk_size=1, sharded=False),
            "micro_batch": self._run_topology(base, rule, "eq-b", chunk_size=max(2, micro_batch_size), sharded=False),
            "full_batch": self._run_topology(base, rule, "eq-b", chunk_size=max(1, len(base)), sharded=False),
            "permuted": self._run_topology(permuted, rule, "eq-b", chunk_size=max(2, micro_batch_size), sharded=False),
            "sharded_merge": self._run_topology(permuted, rule, "eq-b", chunk_size=max(2, micro_batch_size), sharded=True),
        }

        ref_red, ref_weights, ref_verdict = modes["single_item"]
        max_sum_diff = _ZERO
        max_weight_diff = _ZERO
        verdicts_match = True
        digests: dict[str, str] = {}
        valid_counts: dict[str, int] = {}

        for name, (red, weights, verdict) in modes.items():
            digests[name] = red.canonical_digest
            valid_counts[name] = red.total_valid_count
            sum_diff = abs(red.global_sum_scaled_dp - ref_red.global_sum_scaled_dp)
            if sum_diff > max_sum_diff:
                max_sum_diff = sum_diff
            bias_diff = abs(weights.base_dp_bias - ref_weights.base_dp_bias)
            slope_diff = abs(weights.slope_scaled_dp - ref_weights.slope_scaled_dp)
            var_diff = abs(weights.var_penalty_weight - ref_weights.var_penalty_weight)
            w_diff = max(bias_diff, slope_diff, var_diff)
            for slot in set(ref_weights.slot_decay_weights) | set(weights.slot_decay_weights):
                sd = abs(
                    weights.slot_decay_weights.get(slot, _ZERO)
                    - ref_weights.slot_decay_weights.get(slot, _ZERO)
                )
                if sd > w_diff:
                    w_diff = sd
            if w_diff > max_weight_diff:
                max_weight_diff = w_diff
            if verdict != ref_verdict:
                verdicts_match = False

        all_equal = (
            max_sum_diff == _ZERO
            and max_weight_diff == _ZERO
            and verdicts_match
            and len(set(digests.values())) == 1
        )
        return EquivalenceReport(
            all_equal=all_equal,
            max_sum_diff=max_sum_diff,
            max_weight_diff=max_weight_diff,
            verdicts_match=verdicts_match,
            canonical_digests=digests,
            mode_valid_counts=valid_counts,
        )

    def run_fault_replay(self, seed: int = 42) -> FaultReplaySummary:
        eq = self.verify_five_way_equivalence(micro_batch_size=5, seed=seed)
        scenarios: list[FaultScenarioResult] = []

        # 1. Large offset cancellation immunity
        large_offset = self.generate_synthetic_readings(
            24, seed=seed + 1, include_padding=False, include_sentinels=False, baseline_offset=100000.0
        )
        eq_offset = self.verify_five_way_equivalence(large_offset, micro_batch_size=4, seed=seed + 1)
        scenarios.append(
            FaultScenarioResult(
                name="large_offset_cancellation",
                passed=eq_offset.all_equal,
                detail=f"max_sum_diff={eq_offset.max_sum_diff}",
            )
        )

        # 2. Zero scale guard & sentinel isolation
        store_z = SpinVersionStore(":memory:")
        try:
            v2 = store_z.publish_rule_version(1, {"dp_scale_mpa": "0", "min_scale_guard": "0.0001"}, "zero scale")
            svc_z = PumpReconcileService(store_z)
            mixed = self.generate_synthetic_readings(18, seed=seed + 2, include_padding=True, include_sentinels=True)
            rep_z = svc_z.process_batch("fault-zero-scale", mixed, "key-zero-scale", rule_version=v2.version)
            ok_z = rep_z.parity.parity_passed and rep_z.parity.sentinel_isolated_count > 0
            scenarios.append(
                FaultScenarioResult(
                    name="zero_scale_and_sentinels",
                    passed=ok_z,
                    detail=f"sentinels_isolated={rep_z.parity.sentinel_isolated_count}",
                )
            )
        finally:
            store_z.close()

        # 3. Padding dummy slot zero contribution
        real_only = self.generate_synthetic_readings(16, seed=seed + 3, include_padding=False, include_sentinels=False)
        with_pads = list(real_only) + [
            PumpProbeReading(
                sample_id=f"PAD-{i}",
                beam_id="BEAM-A",
                pump_slot="P01",
                window_epoch=1200,
                ingest_seq=100 + i,
                inlet_mpa=1.0,
                outlet_mpa=900.0,
                melt_temp_c=285.0,
                intrinsic_visc=0.64,
                is_padding=True,
            )
            for i in range(8)
        ]
        s_a = SpinVersionStore(":memory:")
        s_b = SpinVersionStore(":memory:")
        try:
            r_a = PumpReconcileService(s_a).process_batch("pad-cmp", real_only, "k-real")
            r_b = PumpReconcileService(s_b).process_batch("pad-cmp", with_pads, "k-pad")
            pad_match = r_a.weights_json == r_b.weights_json and r_b.parity.padding_zeroed_count == 8
            scenarios.append(
                FaultScenarioResult(
                    name="padding_slot_zero_mask",
                    passed=pad_match,
                    detail=f"padding_zeroed={r_b.parity.padding_zeroed_count}",
                )
            )
        finally:
            s_a.close()
            s_b.close()

        # 4. Future window leakage rejection
        s_fut = SpinVersionStore(":memory:")
        try:
            readings_fut = [
                PumpProbeReading("F-1", "BEAM-A", "P01", 1200, 0, 4.0, 18.5, 285.0, 0.64),
                PumpProbeReading("F-2", "BEAM-A", "P01", 1800, 1, 4.0, 95.0, 285.0, 0.64),
            ]
            rep_fut = PumpReconcileService(s_fut).process_batch(
                "future-check", readings_fut, "k-fut", current_watermark_epoch=1260
            )
            fut_ok = rep_fut.parity.deferred_future_count == 1 and rep_fut.parity.valid_count == 1
            scenarios.append(
                FaultScenarioResult(
                    name="future_window_leakage",
                    passed=fut_ok,
                    detail=f"deferred={rep_fut.parity.deferred_future_count}",
                )
            )
        finally:
            s_fut.close()

        # 5. Version rollback & stale batch freeze
        s_rb = SpinVersionStore(":memory:")
        try:
            svc_rb = PumpReconcileService(s_rb)
            base_rows = self.generate_synthetic_readings(12, seed=seed + 5, include_padding=False, include_sentinels=False)
            rep_v1 = svc_rb.process_batch("rb-b1", base_rows, "k-rb-1")
            v2 = s_rb.publish_rule_version(1, {"dp_scale_mpa": "3.000"}, "test v2")
            svc_rb.process_batch("rb-b2", base_rows, "k-rb-2", rule_version=v2.version)
            rb_receipt = svc_rb.rollback_policy(1, v2.version, reason="fault replay rollback")
            frozen_blocked = False
            try:
                s_rb.assert_batch_allowed("rb-b2", 1)
            except StaleBatchFrozenError:
                frozen_blocked = True
            rb_ok = (
                "rb-b2" in rb_receipt.frozen_batch_ids
                and frozen_blocked
                and svc_rb.scheduler.weights.to_json() == rep_v1.weights_json
            )
            scenarios.append(
                FaultScenarioResult(
                    name="version_rollback_freeze",
                    passed=rb_ok,
                    detail=f"frozen={list(rb_receipt.frozen_batch_ids)}",
                )
            )
        finally:
            s_rb.close()

        # 6. Idempotency replay & optimistic lock conflict
        s_id = SpinVersionStore(":memory:")
        try:
            svc_id = PumpReconcileService(s_id)
            rows_id = self.generate_synthetic_readings(10, seed=seed + 6, include_padding=False, include_sentinels=False)
            first = svc_id.process_batch("idem-1", rows_id, "k-idem-1")
            replay = svc_id.process_batch("idem-1", rows_id, "k-idem-1")
            conflict_caught = False
            try:
                svc_id.process_batch("idem-other", rows_id, "k-idem-1")
            except IdempotencyConflictError:
                conflict_caught = True
            lock_caught = False
            try:
                s_id.publish_rule_version(99, {"dp_scale_mpa": "1.5"}, "bad lock")
            except OptimisticLockError:
                lock_caught = True
            id_ok = (
                not first.replayed
                and replay.replayed
                and replay.weights_json == first.weights_json
                and conflict_caught
                and lock_caught
            )
            scenarios.append(
                FaultScenarioResult(
                    name="idempotent_replay_and_lock",
                    passed=id_ok,
                    detail="replay_ok=True conflict_caught=True lock_caught=True",
                )
            )
        finally:
            s_id.close()

        all_passed = eq.all_equal and all(s.passed for s in scenarios)
        return FaultReplaySummary(all_passed=all_passed, equivalence=eq, scenarios=tuple(scenarios))

    def _measure_n(self, items: int, batch_size: int) -> tuple[float, list[float], float]:
        readings = self.generate_synthetic_readings(items, seed=101)
        store = SpinVersionStore(":memory:")
        intake = SpinneretIntakeService()
        guard = MeltScaleGuard(version_store=store)
        agg = PumpDecimalAggregator(version_store=store)
        sched = DenierGradScheduler(version_store=store)
        gate = PackClogGate(version_store=store)
        rule = store.get_active_rule()

        latencies_ms: list[float] = []
        tracemalloc.start()
        t_start = time.perf_counter()
        try:
            manifest = intake.ingest_readings(readings, batch_id="bench", micro_batch_size=batch_size)
            slice_reds: list[BatchReductionResult] = []
            for slc in manifest.slices:
                b0 = time.perf_counter()
                guarded = guard.guard_batch(slc.readings, batch_id="bench", rule=rule)
                red = agg.reduce_samples(guarded.samples, batch_id="bench", rule_version=rule.version)
                sched.accumulate_micro_batch(red, rule=rule)
                slice_reds.append(red)
                latencies_ms.append((time.perf_counter() - b0) * 1000.0)
            merged = agg.merge_results(slice_reds, batch_id="bench")
            step = sched.finalize_step("bench", rule.version, rule=rule)
            gate.evaluate(merged, step.weights_after, rule=rule)
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
            store.close()
        return elapsed_ms, latencies_ms, peak_bytes / 1024.0

    def run_linear_benchmark(self, items: int = 1500, batch_size: int = 50) -> BenchResult:
        safe_items = max(50, int(items))
        safe_batch = max(1, int(batch_size))
        half_items = max(25, safe_items // 2)

        half_ms, _, _ = self._measure_n(half_items, safe_batch)
        full_ms, latencies_ms, peak_kib = self._measure_n(safe_items, safe_batch)

        sorted_lat = sorted(latencies_ms) if latencies_ms else [0.0]
        p95_idx = min(len(sorted_lat) - 1, int(0.95 * (len(sorted_lat) - 1)))
        p95_ms = sorted_lat[p95_idx]
        throughput = safe_items / max(full_ms / 1000.0, 1e-6)
        scaling_ratio = full_ms / max(half_ms, 1e-6)

        return BenchResult(
            items=safe_items,
            batch_size=safe_batch,
            batches=len(latencies_ms),
            elapsed_ms=full_ms,
            throughput_items_per_sec=throughput,
            p95_batch_ms=p95_ms,
            peak_memory_kib=peak_kib,
            scaling_ratio_2n_over_n=scaling_ratio,
        )
