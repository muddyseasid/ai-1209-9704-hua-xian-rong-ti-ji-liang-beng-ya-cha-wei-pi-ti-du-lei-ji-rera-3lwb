"""Filter-pack clogging arbitration and outlier pump shard quarantine."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN, localcontext

from spin_pump_reduce.denier_grad_sched.contracts import DecayWeightVector
from spin_pump_reduce.pack_clog_gate.contracts import (
    ClogGateVersionError,
    ManifoldDecision,
    PumpClogVerdict,
)
from spin_pump_reduce.pump_decimal_agg.contracts import BatchReductionResult
from spin_pump_reduce.spin_version_store.contracts import SpinRuleVersion, StaleBatchFrozenError
from spin_pump_reduce.spin_version_store.service import SpinVersionStore

_ZERO = Decimal("0.0000")
_ONE = Decimal("1.0000")
_QUARANTINE_WEIGHT = Decimal("0.1000")
_QUANT_4 = Decimal("0.0001")
_PREC = 50


class PackClogGate:
    """Arbitrates pack replacement vs sensor-shard quarantine using canonical reduction moments."""

    def __init__(self, version_store: SpinVersionStore | None = None) -> None:
        self._store = version_store

    def _resolve_rule(
        self, batch_id: str, rule_version: int, rule: SpinRuleVersion | None
    ) -> SpinRuleVersion:
        if self._store is not None:
            try:
                active = self._store.assert_batch_allowed(batch_id, rule_version)
            except StaleBatchFrozenError as exc:
                raise ClogGateVersionError(str(exc)) from exc
            return rule if rule is not None and rule.version == active.version else active
        if rule is None:
            raise ClogGateVersionError("explicit SpinRuleVersion required when no store is attached")
        if rule.version != rule_version:
            raise ClogGateVersionError(f"rule version mismatch: {rule.version} vs {rule_version}")
        return rule

    def evaluate(
        self,
        reduction: BatchReductionResult,
        weights: DecayWeightVector,
        rule: SpinRuleVersion | None = None,
    ) -> ManifoldDecision:
        resolved = self._resolve_rule(reduction.batch_id, reduction.rule_version, rule)
        verdicts: list[PumpClogVerdict] = []
        replace_slots: list[str] = []
        warn_slots: list[str] = []
        quarantined_slots: list[str] = []

        valid_entries = [e for e in reduction.channels if e.valid_count > 0 and e.sum_weight > Decimal("0")]

        def _median(vals: list[Decimal]) -> Decimal:
            ordered = sorted(vals)
            mid = len(ordered) // 2
            if len(ordered) % 2 == 1:
                return ordered[mid]
            return (ordered[mid - 1] + ordered[mid]) / Decimal("2")

        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            min_std = max(resolved.min_scale_guard, Decimal("0.2500"))

            for entry in reduction.channels:
                slot_id = f"{entry.key.beam_id}:{entry.key.pump_slot}"
                if entry.valid_count <= 0 or entry.sum_weight <= Decimal("0"):
                    verdicts.append(
                        PumpClogVerdict(
                            window_id=entry.key.window_id,
                            beam_id=entry.key.beam_id,
                            pump_slot=entry.key.pump_slot,
                            action="NO_VALID_SAMPLES",
                            clog_score=_ZERO,
                            downweight_factor=_ZERO,
                            deviation_z=_ZERO,
                            valid_count=0,
                            reason="all_slots_masked_or_isolated",
                        )
                    )
                    continue

                slot_weight = weights.slot_decay_weights.get(entry.key.pump_slot, Decimal("1.0"))
                clog_score = (abs(entry.mean_scaled_dp) * abs(slot_weight)).quantize(_QUANT_4)

                peer_means = [other.mean_scaled_dp for other in valid_entries if other.key != entry.key]
                if len(peer_means) >= 2:
                    peer_ref = _median(peer_means)
                    peer_mad = _median([abs(m - peer_ref) for m in peer_means])
                    spread_ref = max(peer_mad * Decimal("1.4826"), min_std)
                else:
                    peer_ref = reduction.global_mean_scaled_dp
                    spread_ref = min_std

                deviation_z = (abs(entry.mean_scaled_dp - peer_ref) / spread_ref).quantize(_QUANT_4)
                channel_std = (
                    entry.variance_scaled_dp.sqrt() if entry.variance_scaled_dp > Decimal("0") else Decimal("0")
                )

                is_outlier_spike = (
                    len(valid_entries) >= 3
                    and deviation_z >= resolved.outlier_shard_ratio
                    and channel_std >= resolved.warn_dp_z
                )

                if is_outlier_spike:
                    action = "QUARANTINED"
                    downweight = _QUARANTINE_WEIGHT
                    reason = "outlier_pump_shard_spike"
                    quarantined_slots.append(slot_id)
                elif clog_score >= resolved.replace_pack_dp_z:
                    action = "REPLACE_PACK"
                    downweight = _ONE
                    reason = "sustained_filter_pack_dp_exceeded"
                    replace_slots.append(slot_id)
                elif clog_score >= resolved.warn_dp_z:
                    action = "WARN_WATCH"
                    downweight = _ONE
                    reason = "gradual_pack_buildup_tail_preserved"
                    warn_slots.append(slot_id)
                else:
                    action = "NORMAL"
                    downweight = _ONE
                    reason = "within_nominal_dp_envelope"

                verdicts.append(
                    PumpClogVerdict(
                        window_id=entry.key.window_id,
                        beam_id=entry.key.beam_id,
                        pump_slot=entry.key.pump_slot,
                        action=action,
                        clog_score=clog_score,
                        downweight_factor=downweight,
                        deviation_z=deviation_z,
                        valid_count=entry.valid_count,
                        reason=reason,
                    )
                )

        if replace_slots:
            overall = "REPLACE_REQUIRED"
        elif quarantined_slots or warn_slots:
            overall = "ATTENTION_REQUIRED"
        else:
            overall = "NOMINAL"

        return ManifoldDecision(
            batch_id=reduction.batch_id,
            rule_version=resolved.version,
            overall_status=overall,
            replace_pack_slots=tuple(sorted(set(replace_slots))),
            warn_slots=tuple(sorted(set(warn_slots))),
            quarantined_slots=tuple(sorted(set(quarantined_slots))),
            verdicts=tuple(verdicts),
        )
