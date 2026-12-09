"""Contracts for melt scale guarding, sentinel isolation, and padding slot masking."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


class RuleVersionMismatchError(RuntimeError):
    """Raised when scaling is attempted under a mismatched or frozen rule version."""


@dataclass(frozen=True)
class GuardedPumpSample:
    """Scaled and sentinel-guarded metering-pump observation with exact Decimal features."""

    sample_id: str
    beam_id: str
    pump_slot: str
    window_id: str
    window_epoch: int
    shard_id: str
    rule_version: int
    valid: bool
    is_padding: bool
    sentinel_isolated: bool
    isolation_reason: str
    effective_weight: Decimal
    raw_dp_mpa: Decimal
    centered_dp_mpa: Decimal
    scaled_dp: Decimal


@dataclass(frozen=True)
class ScaleGuardStats:
    """Diagnostic counts produced during guarding and scaling of a batch."""

    total_samples: int
    valid_count: int
    padding_zeroed_count: int
    sentinel_isolated_count: int
    zero_scale_guard_applied: bool


@dataclass(frozen=True)
class ScaleGuardBatch:
    """Guarded samples and aggregate diagnostics for downstream canonical reduction."""

    batch_id: str
    rule_version: int
    samples: tuple[GuardedPumpSample, ...]
    stats: ScaleGuardStats
