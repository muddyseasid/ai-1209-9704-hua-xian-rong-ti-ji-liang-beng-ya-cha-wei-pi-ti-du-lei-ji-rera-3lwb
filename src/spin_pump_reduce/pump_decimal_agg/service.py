"""Canonical-key Decimal reduction invariant to permutation, micro-batch size, and shards."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from typing import Sequence

from spin_pump_reduce.melt_scale_guard.contracts import GuardedPumpSample
from spin_pump_reduce.pump_decimal_agg.contracts import (
    BatchReductionResult,
    PumpAggregateEntry,
    PumpChannelKey,
    ReductionVersionConflictError,
)
from spin_pump_reduce.spin_version_store.contracts import StaleBatchFrozenError
from spin_pump_reduce.spin_version_store.service import SpinVersionStore

_ZERO = Decimal("0")
_QUANT_OUT = Decimal("0.000000000000001")
_PREC = 60


def _finalize_moments(
    sum_w: Decimal, sum_x: Decimal, sum_x2: Decimal
) -> tuple[Decimal, Decimal]:
    if sum_w <= _ZERO:
        return _ZERO, _ZERO
    with localcontext() as ctx:
        ctx.prec = _PREC
        ctx.rounding = ROUND_HALF_EVEN
        mean = sum_x / sum_w
        second_moment = sum_x2 / sum_w
        var = second_moment - (mean * mean)
        if var < _ZERO:
            var = _ZERO
        return mean.quantize(_QUANT_OUT), var.quantize(_QUANT_OUT)


class _ChannelAccumulator:
    __slots__ = (
        "valid_count",
        "padding_count",
        "sentinel_count",
        "sum_weight",
        "sum_centered_dp",
        "sum_scaled_dp",
        "sum_sq_scaled_dp",
    )

    def __init__(self) -> None:
        self.valid_count = 0
        self.padding_count = 0
        self.sentinel_count = 0
        self.sum_weight = _ZERO
        self.sum_centered_dp = _ZERO
        self.sum_scaled_dp = _ZERO
        self.sum_sq_scaled_dp = _ZERO


class PumpDecimalAggregator:
    """Reduces guarded pump samples into canonical Decimal buckets and supports associative merges."""

    def __init__(self, version_store: SpinVersionStore | None = None) -> None:
        self._store = version_store

    def _verify_rule_version(self, batch_id: str, rule_version: int) -> None:
        if self._store is None:
            return
        try:
            self._store.assert_batch_allowed(batch_id, rule_version)
        except StaleBatchFrozenError as exc:
            raise ReductionVersionConflictError(str(exc)) from exc

    @staticmethod
    def _build_digest(rule_version: int, entries: Sequence[PumpAggregateEntry]) -> str:
        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN

            def _fmt(val: Decimal) -> str:
                norm = val.normalize()
                return "0" if norm == _ZERO else str(norm)

            payload = {
                "rule_version": rule_version,
                "channels": [
                    [
                        e.key.window_id,
                        e.key.beam_id,
                        e.key.pump_slot,
                        e.valid_count,
                        e.padding_count,
                        e.sentinel_count,
                        _fmt(e.sum_weight),
                        _fmt(e.sum_centered_dp),
                        _fmt(e.sum_scaled_dp),
                        _fmt(e.sum_sq_scaled_dp),
                    ]
                    for e in entries
                ],
            }
        return hashlib.sha256(
            json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        ).hexdigest()

    def _finalize_from_buckets(
        self, batch_id: str, rule_version: int, buckets: dict[PumpChannelKey, _ChannelAccumulator]
    ) -> BatchReductionResult:
        entries: list[PumpAggregateEntry] = []
        total_valid = 0
        total_pad = 0
        total_sent = 0
        g_w = _ZERO
        g_centered = _ZERO
        g_scaled = _ZERO
        g_sq = _ZERO

        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            for key in sorted(buckets):
                acc = buckets[key]
                mean_dp, var_dp = _finalize_moments(acc.sum_weight, acc.sum_scaled_dp, acc.sum_sq_scaled_dp)
                entries.append(
                    PumpAggregateEntry(
                        key=key,
                        valid_count=acc.valid_count,
                        padding_count=acc.padding_count,
                        sentinel_count=acc.sentinel_count,
                        sum_weight=acc.sum_weight,
                        sum_centered_dp=acc.sum_centered_dp,
                        sum_scaled_dp=acc.sum_scaled_dp,
                        sum_sq_scaled_dp=acc.sum_sq_scaled_dp,
                        mean_scaled_dp=mean_dp,
                        variance_scaled_dp=var_dp,
                    )
                )
                total_valid += acc.valid_count
                total_pad += acc.padding_count
                total_sent += acc.sentinel_count
                g_w += acc.sum_weight
                g_centered += acc.sum_centered_dp
                g_scaled += acc.sum_scaled_dp
                g_sq += acc.sum_sq_scaled_dp

        g_mean, g_var = _finalize_moments(g_w, g_scaled, g_sq)
        digest = self._build_digest(rule_version, entries)
        return BatchReductionResult(
            batch_id=batch_id,
            rule_version=rule_version,
            total_valid_count=total_valid,
            total_padding_count=total_pad,
            total_sentinel_count=total_sent,
            total_weight=g_w,
            global_sum_centered_dp=g_centered,
            global_sum_scaled_dp=g_scaled,
            global_sum_sq_scaled_dp=g_sq,
            global_mean_scaled_dp=g_mean,
            global_variance_scaled_dp=g_var,
            channels=tuple(entries),
            canonical_digest=digest,
        )

    def reduce_samples(
        self,
        samples: Sequence[GuardedPumpSample],
        batch_id: str,
        rule_version: int,
    ) -> BatchReductionResult:
        self._verify_rule_version(batch_id, rule_version)
        buckets: dict[PumpChannelKey, _ChannelAccumulator] = {}

        # Canonical sort before accumulation ensures deterministic traversal regardless of input order
        ordered = sorted(
            samples,
            key=lambda s: (s.window_id, s.beam_id, s.pump_slot, s.sample_id),
        )
        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            for sample in ordered:
                if sample.rule_version != rule_version:
                    raise ReductionVersionConflictError(
                        f"sample {sample.sample_id} carries rule v{sample.rule_version}, expected v{rule_version}"
                    )
                key = PumpChannelKey(
                    window_id=sample.window_id,
                    beam_id=sample.beam_id,
                    pump_slot=sample.pump_slot,
                )
                acc = buckets.get(key)
                if acc is None:
                    acc = _ChannelAccumulator()
                    buckets[key] = acc

                if sample.is_padding:
                    acc.padding_count += 1
                    continue
                if sample.sentinel_isolated or not sample.valid:
                    acc.sentinel_count += 1
                    continue

                w = sample.effective_weight
                acc.valid_count += 1
                acc.sum_weight += w
                acc.sum_centered_dp += sample.centered_dp_mpa * w
                acc.sum_scaled_dp += sample.scaled_dp * w
                acc.sum_sq_scaled_dp += (sample.scaled_dp * sample.scaled_dp) * w

        return self._finalize_from_buckets(batch_id, rule_version, buckets)

    def merge_results(
        self,
        results: Sequence[BatchReductionResult],
        batch_id: str | None = None,
    ) -> BatchReductionResult:
        if not results:
            raise ValueError("cannot merge empty reduction results")
        target_version = results[0].rule_version
        target_batch = batch_id or results[0].batch_id
        self._verify_rule_version(target_batch, target_version)

        buckets: dict[PumpChannelKey, _ChannelAccumulator] = {}
        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            for res in results:
                if res.rule_version != target_version:
                    raise ReductionVersionConflictError(
                        f"cannot merge reduction v{res.rule_version} with v{target_version}"
                    )
                for entry in res.channels:
                    acc = buckets.get(entry.key)
                    if acc is None:
                        acc = _ChannelAccumulator()
                        buckets[entry.key] = acc
                    acc.valid_count += entry.valid_count
                    acc.padding_count += entry.padding_count
                    acc.sentinel_count += entry.sentinel_count
                    acc.sum_weight += entry.sum_weight
                    acc.sum_centered_dp += entry.sum_centered_dp
                    acc.sum_scaled_dp += entry.sum_scaled_dp
                    acc.sum_sq_scaled_dp += entry.sum_sq_scaled_dp

        return self._finalize_from_buckets(target_batch, target_version, buckets)
