"""Deterministic micro-batch gradient accumulation, L2 clipping, and versioned schedule."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN, localcontext

from spin_pump_reduce.denier_grad_sched.contracts import (
    AccumulatedBufferState,
    DecayWeightVector,
    GradientScheduleError,
    GradientStepReceipt,
)
from spin_pump_reduce.pump_decimal_agg.contracts import BatchReductionResult
from spin_pump_reduce.spin_version_store.contracts import SpinRuleVersion, StaleBatchFrozenError
from spin_pump_reduce.spin_version_store.service import SpinVersionStore

_ZERO = Decimal("0")
_ONE = Decimal("1")
_QUANT_12 = Decimal("0.000000000001")
_PREC = 50


class DenierGradScheduler:
    """Accumulates micro-batch statistics in Decimal and executes versioned clipped updates."""

    def __init__(
        self,
        version_store: SpinVersionStore | None = None,
        initial_weights: DecayWeightVector | None = None,
        initial_step: int = 0,
    ) -> None:
        self._store = version_store
        self._weights = initial_weights or DecayWeightVector()
        self._step_index = int(initial_step)
        self._buffer_rule_version: int | None = None
        self._micro_batches = 0
        self._acc_weight = _ZERO
        self._acc_scaled = _ZERO
        self._acc_sq = _ZERO
        self._acc_slot_weight: dict[str, Decimal] = {}
        self._acc_slot_scaled: dict[str, Decimal] = {}

    @property
    def weights(self) -> DecayWeightVector:
        return self._weights

    @property
    def step_index(self) -> int:
        return self._step_index

    def clear_accumulator(self) -> None:
        self._buffer_rule_version = None
        self._micro_batches = 0
        self._acc_weight = _ZERO
        self._acc_scaled = _ZERO
        self._acc_sq = _ZERO
        self._acc_slot_weight.clear()
        self._acc_slot_scaled.clear()

    def restore_checkpoint_state(self, weights_json: str, step_index: int) -> None:
        self.clear_accumulator()
        self._weights = DecayWeightVector.from_json(weights_json)
        self._step_index = int(step_index)

    def sync_with_store(self) -> SpinRuleVersion:
        if self._store is None:
            raise GradientScheduleError("no SpinVersionStore attached")
        active = self._store.get_active_rule()
        if self._buffer_rule_version is not None and self._buffer_rule_version != active.version:
            self.clear_accumulator()
        return active

    def buffer_state(self, fallback_version: int = 1) -> AccumulatedBufferState:
        return AccumulatedBufferState(
            rule_version=self._buffer_rule_version if self._buffer_rule_version is not None else fallback_version,
            micro_batches_accumulated=self._micro_batches,
            accumulated_weight=self._acc_weight,
            slot_count=len(self._acc_slot_weight),
        )

    def _resolve_rule(self, batch_id: str, rule_version: int, rule: SpinRuleVersion | None) -> SpinRuleVersion:
        if self._store is not None:
            try:
                active = self._store.assert_batch_allowed(batch_id, rule_version)
            except StaleBatchFrozenError as exc:
                self.clear_accumulator()
                raise GradientScheduleError(str(exc)) from exc
            return rule if rule is not None and rule.version == active.version else active
        if rule is None:
            raise GradientScheduleError("explicit SpinRuleVersion required when no store is attached")
        if rule.version != rule_version:
            raise GradientScheduleError(f"rule version mismatch: {rule.version} vs {rule_version}")
        return rule

    def accumulate_micro_batch(
        self,
        reduction: BatchReductionResult,
        rule: SpinRuleVersion | None = None,
    ) -> AccumulatedBufferState:
        resolved = self._resolve_rule(reduction.batch_id, reduction.rule_version, rule)
        if self._buffer_rule_version is not None and self._buffer_rule_version != resolved.version:
            raise GradientScheduleError(
                f"cannot mix micro-batch v{resolved.version} into accumulator v{self._buffer_rule_version}"
            )
        self._buffer_rule_version = resolved.version
        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            self._micro_batches += 1
            self._acc_weight += reduction.total_weight
            self._acc_scaled += reduction.global_sum_scaled_dp
            self._acc_sq += reduction.global_sum_sq_scaled_dp
            for entry in reduction.channels:
                slot = entry.key.pump_slot
                self._acc_slot_weight[slot] = self._acc_slot_weight.get(slot, _ZERO) + entry.sum_weight
                self._acc_slot_scaled[slot] = self._acc_slot_scaled.get(slot, _ZERO) + entry.sum_scaled_dp
        return self.buffer_state(resolved.version)

    def effective_learning_rate(self, rule: SpinRuleVersion, step_idx: int) -> Decimal:
        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            decay_denom = _ONE + Decimal("0.05") * Decimal(max(0, step_idx))
            return (rule.base_lr / decay_denom).quantize(_QUANT_12)

    def finalize_step(
        self,
        batch_id: str,
        rule_version: int,
        rule: SpinRuleVersion | None = None,
    ) -> GradientStepReceipt:
        resolved = self._resolve_rule(batch_id, rule_version, rule)
        if self._buffer_rule_version is not None and self._buffer_rule_version != resolved.version:
            self.clear_accumulator()
            raise GradientScheduleError(
                f"stale accumulator v{self._buffer_rule_version} invalidated for active v{resolved.version}"
            )

        weights_before = self._weights
        consumed = self._micro_batches
        lr = self.effective_learning_rate(resolved, self._step_index)

        if self._acc_weight <= _ZERO:
            self.clear_accumulator()
            next_step = self._step_index + 1
            self._step_index = next_step
            return GradientStepReceipt(
                batch_id=batch_id,
                rule_version=resolved.version,
                step_index=next_step,
                effective_lr=lr,
                raw_grad_norm=_ZERO.quantize(_QUANT_12),
                clipped_grad_norm=_ZERO.quantize(_QUANT_12),
                was_clipped=False,
                micro_batches_consumed=consumed,
                weights_before=weights_before,
                weights_after=weights_before,
            )

        with localcontext() as ctx:
            ctx.prec = _PREC
            ctx.rounding = ROUND_HALF_EVEN
            mean_s = self._acc_scaled / self._acc_weight
            mean_sq = self._acc_sq / self._acc_weight
            var_s = max(_ZERO, mean_sq - mean_s * mean_s)

            g_bias = (weights_before.base_dp_bias - mean_s) + (resolved.l2_decay * weights_before.base_dp_bias)
            g_slope = (weights_before.slope_scaled_dp * mean_sq - mean_s) + (
                resolved.l2_decay * weights_before.slope_scaled_dp
            )
            g_var = (weights_before.var_penalty_weight - var_s) + (
                resolved.l2_decay * weights_before.var_penalty_weight
            )

            slot_grads: dict[str, Decimal] = {}
            all_slots = sorted(set(weights_before.slot_decay_weights) | set(self._acc_slot_weight))
            for slot in all_slots:
                w_old = weights_before.slot_decay_weights.get(slot, _ONE)
                sw = self._acc_slot_weight.get(slot, _ZERO)
                if sw > _ZERO:
                    s_mean = self._acc_slot_scaled[slot] / sw
                    target = _ONE + Decimal("0.25") * s_mean
                    slot_grads[slot] = (w_old - target) + (resolved.l2_decay * w_old)
                else:
                    slot_grads[slot] = _ZERO

            sq_norm = g_bias * g_bias + g_slope * g_slope + g_var * g_var
            for sg in slot_grads.values():
                sq_norm += sg * sg
            raw_norm = sq_norm.sqrt() if sq_norm > _ZERO else _ZERO

            scale = _ONE
            was_clipped = False
            if resolved.clip_norm > _ZERO and raw_norm > resolved.clip_norm:
                scale = resolved.clip_norm / raw_norm
                was_clipped = True

            clipped_norm = (raw_norm * scale).quantize(_QUANT_12)
            new_bias = (weights_before.base_dp_bias - lr * g_bias * scale).quantize(_QUANT_12)
            new_slope = (weights_before.slope_scaled_dp - lr * g_slope * scale).quantize(_QUANT_12)
            new_var = (weights_before.var_penalty_weight - lr * g_var * scale).quantize(_QUANT_12)
            new_slots = {
                slot: (weights_before.slot_decay_weights.get(slot, _ONE) - lr * slot_grads[slot] * scale).quantize(
                    _QUANT_12
                )
                for slot in all_slots
            }

        updated = DecayWeightVector(
            base_dp_bias=new_bias,
            slope_scaled_dp=new_slope,
            var_penalty_weight=new_var,
            slot_decay_weights=new_slots,
        )
        self._weights = updated
        self._step_index += 1
        self.clear_accumulator()

        return GradientStepReceipt(
            batch_id=batch_id,
            rule_version=resolved.version,
            step_index=self._step_index,
            effective_lr=lr,
            raw_grad_norm=raw_norm.quantize(_QUANT_12),
            clipped_grad_norm=clipped_norm,
            was_clipped=was_clipped,
            micro_batches_consumed=consumed,
            weights_before=weights_before,
            weights_after=updated,
        )
