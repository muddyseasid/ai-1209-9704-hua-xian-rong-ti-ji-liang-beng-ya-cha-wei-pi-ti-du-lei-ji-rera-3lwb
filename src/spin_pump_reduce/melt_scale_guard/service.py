"""Melt feature scaling, probe sentinel isolation, and dummy slot zero-masking."""

from __future__ import annotations

import math
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from typing import Sequence

from spin_pump_reduce.melt_scale_guard.contracts import (
    GuardedPumpSample,
    RuleVersionMismatchError,
    ScaleGuardBatch,
    ScaleGuardStats,
)
from spin_pump_reduce.spin_version_store.contracts import SpinRuleVersion, StaleBatchFrozenError
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading

_QUANT_12 = Decimal("0.000000000001")
_SENTINEL_EXACT = frozenset({-9999.0, -999.0, 999.0, 9999.0, -32768.0, 32767.0})
_TEMP_SLOPE = Decimal("0.0045")
_MIN_FACTOR = Decimal("0.4000")
_MAX_FACTOR = Decimal("2.5000")
_ZERO = Decimal("0")


def _clamp_decimal(value: Decimal, low: Decimal, high: Decimal) -> Decimal:
    if value < low:
        return low
    if value > high:
        return high
    return value


class MeltScaleGuard:
    """Guards metering-pump readings against sentinels, dummy slots, zero scale, and stale rules."""

    def __init__(self, version_store: SpinVersionStore | None = None, window_span_sec: int = 60) -> None:
        self._store = version_store
        self._window_span_sec = max(1, int(window_span_sec))

    def _window_id(self, window_epoch: int) -> str:
        return f"W{window_epoch // self._window_span_sec:06d}"

    def _resolve_rule(self, batch_id: str, rule_version: int | None, rule: SpinRuleVersion | None) -> SpinRuleVersion:
        if rule is not None:
            if rule_version is not None and rule.version != rule_version:
                raise RuleVersionMismatchError(
                    f"explicit rule v{rule.version} does not match requested v{rule_version}"
                )
            if self._store is not None:
                try:
                    self._store.assert_batch_allowed(batch_id, rule.version)
                except StaleBatchFrozenError as exc:
                    raise RuleVersionMismatchError(str(exc)) from exc
            return rule
        if self._store is not None:
            active = self._store.get_active_rule()
            target_ver = active.version if rule_version is None else rule_version
            try:
                return self._store.assert_batch_allowed(batch_id, target_ver)
            except StaleBatchFrozenError as exc:
                raise RuleVersionMismatchError(str(exc)) from exc
        raise RuleVersionMismatchError("MeltScaleGuard requires either version_store or explicit rule")

    @staticmethod
    def _check_sentinel(reading: PumpProbeReading) -> str:
        if reading.probe_status.upper() != "OK":
            return f"probe_status:{reading.probe_status}"
        numeric_fields = (
            reading.inlet_mpa,
            reading.outlet_mpa,
            reading.melt_temp_c,
            reading.intrinsic_visc,
            reading.weight_hint,
        )
        for val in numeric_fields:
            if not math.isfinite(val):
                return "non_finite_value"
            if val in _SENTINEL_EXACT:
                return "sentinel_code"
        if not (150.0 <= reading.melt_temp_c <= 420.0):
            return "temp_out_of_range"
        if not (0.05 <= reading.intrinsic_visc <= 4.50):
            return "visc_out_of_range"
        if reading.inlet_mpa < -10.0 or reading.outlet_mpa < -10.0 or reading.outlet_mpa > 5000000.0:
            return "pressure_out_of_range"
        if reading.weight_hint <= 0.0:
            return "non_positive_weight"
        return ""

    def guard_reading(self, reading: PumpProbeReading, rule: SpinRuleVersion) -> GuardedPumpSample:
        window_id = self._window_id(reading.window_epoch)
        if reading.is_padding:
            return GuardedPumpSample(
                sample_id=reading.sample_id,
                beam_id=reading.beam_id,
                pump_slot=reading.pump_slot,
                window_id=window_id,
                window_epoch=reading.window_epoch,
                shard_id=reading.shard_id,
                rule_version=rule.version,
                valid=False,
                is_padding=True,
                sentinel_isolated=False,
                isolation_reason="masked_padding_slot",
                effective_weight=_ZERO,
                raw_dp_mpa=_ZERO,
                centered_dp_mpa=_ZERO,
                scaled_dp=_ZERO,
            )

        sentinel_reason = self._check_sentinel(reading)
        if sentinel_reason:
            return GuardedPumpSample(
                sample_id=reading.sample_id,
                beam_id=reading.beam_id,
                pump_slot=reading.pump_slot,
                window_id=window_id,
                window_epoch=reading.window_epoch,
                shard_id=reading.shard_id,
                rule_version=rule.version,
                valid=False,
                is_padding=False,
                sentinel_isolated=True,
                isolation_reason=sentinel_reason,
                effective_weight=_ZERO,
                raw_dp_mpa=_ZERO,
                centered_dp_mpa=_ZERO,
                scaled_dp=_ZERO,
            )

        with localcontext() as ctx:
            ctx.prec = 50
            ctx.rounding = ROUND_HALF_EVEN
            inlet = Decimal(str(reading.inlet_mpa))
            outlet = Decimal(str(reading.outlet_mpa))
            temp = Decimal(str(reading.melt_temp_c))
            visc = Decimal(str(reading.intrinsic_visc))
            weight = Decimal(str(reading.weight_hint)).quantize(_QUANT_12)

            raw_dp = (outlet - inlet).quantize(_QUANT_12)
            centered_dp = (raw_dp - rule.dp_baseline_mpa).quantize(_QUANT_12)

            temp_factor = _clamp_decimal(
                Decimal("1") + (temp - rule.ref_temp_c) * _TEMP_SLOPE,
                Decimal("0.5000"),
                Decimal("2.0000"),
            )
            visc_factor = _clamp_decimal(
                rule.ref_visc_dl_g / visc,
                _MIN_FACTOR,
                _MAX_FACTOR,
            )
            compensated_dp = centered_dp * temp_factor * visc_factor
            denom = max(abs(rule.dp_scale_mpa), rule.min_scale_guard, Decimal("0.000000001"))
            scaled_dp = (compensated_dp / denom).quantize(_QUANT_12)

        return GuardedPumpSample(
            sample_id=reading.sample_id,
            beam_id=reading.beam_id,
            pump_slot=reading.pump_slot,
            window_id=window_id,
            window_epoch=reading.window_epoch,
            shard_id=reading.shard_id,
            rule_version=rule.version,
            valid=True,
            is_padding=False,
            sentinel_isolated=False,
            isolation_reason="",
            effective_weight=weight,
            raw_dp_mpa=raw_dp,
            centered_dp_mpa=centered_dp,
            scaled_dp=scaled_dp,
        )

    def guard_batch(
        self,
        readings: Sequence[PumpProbeReading],
        batch_id: str,
        rule_version: int | None = None,
        rule: SpinRuleVersion | None = None,
    ) -> ScaleGuardBatch:
        resolved_rule = self._resolve_rule(batch_id, rule_version, rule)
        zero_guard_applied = abs(resolved_rule.dp_scale_mpa) < resolved_rule.min_scale_guard
        samples = tuple(self.guard_reading(item, resolved_rule) for item in readings)
        valid_count = sum(1 for s in samples if s.valid)
        padding_count = sum(1 for s in samples if s.is_padding)
        sentinel_count = sum(1 for s in samples if s.sentinel_isolated)
        stats = ScaleGuardStats(
            total_samples=len(samples),
            valid_count=valid_count,
            padding_zeroed_count=padding_count,
            sentinel_isolated_count=sentinel_count,
            zero_scale_guard_applied=zero_guard_applied,
        )
        return ScaleGuardBatch(
            batch_id=batch_id,
            rule_version=resolved_rule.version,
            samples=samples,
            stats=stats,
        )
