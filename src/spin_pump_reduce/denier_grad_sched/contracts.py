"""Contracts for micro-batch pressure-decay gradient accumulation and learning schedule."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal


class GradientScheduleError(RuntimeError):
    """Raised when gradient accumulation encounters a version mismatch or stale state."""


@dataclass(frozen=True)
class DecayWeightVector:
    """Pressure-decay model weights maintained across committed macro-batches."""

    base_dp_bias: Decimal = Decimal("0.000000000000")
    slope_scaled_dp: Decimal = Decimal("1.000000000000")
    var_penalty_weight: Decimal = Decimal("0.250000000000")
    slot_decay_weights: dict[str, Decimal] = field(default_factory=dict)

    def to_json(self) -> str:
        payload = {
            "base_dp_bias": str(self.base_dp_bias),
            "slope_scaled_dp": str(self.slope_scaled_dp),
            "var_penalty_weight": str(self.var_penalty_weight),
            "slot_decay_weights": {k: str(self.slot_decay_weights[k]) for k in sorted(self.slot_decay_weights)},
        }
        return json.dumps(payload, separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_json(cls, raw: str) -> DecayWeightVector:
        if not raw or raw == "{}":
            return cls()
        data = json.loads(raw)
        slots = {str(k): Decimal(str(v)) for k, v in (data.get("slot_decay_weights") or {}).items()}
        return cls(
            base_dp_bias=Decimal(str(data.get("base_dp_bias", "0.000000000000"))),
            slope_scaled_dp=Decimal(str(data.get("slope_scaled_dp", "1.000000000000"))),
            var_penalty_weight=Decimal(str(data.get("var_penalty_weight", "0.250000000000"))),
            slot_decay_weights=slots,
        )


@dataclass(frozen=True)
class AccumulatedBufferState:
    """Snapshot of pending micro-batch gradient accumulation before macro-step commit."""

    rule_version: int
    micro_batches_accumulated: int
    accumulated_weight: Decimal
    slot_count: int


@dataclass(frozen=True)
class GradientStepReceipt:
    """Outcome of applying clipped accumulated gradients for one macro-batch step."""

    batch_id: str
    rule_version: int
    step_index: int
    effective_lr: Decimal
    raw_grad_norm: Decimal
    clipped_grad_norm: Decimal
    was_clipped: bool
    micro_batches_consumed: int
    weights_before: DecayWeightVector
    weights_after: DecayWeightVector
