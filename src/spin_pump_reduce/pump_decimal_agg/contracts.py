"""Contracts for permutation-invariant high-precision Decimal pump reduction."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


class ReductionVersionConflictError(RuntimeError):
    """Raised when merging or finalizing reductions from incompatible rule versions."""


@dataclass(frozen=True, order=True)
class PumpChannelKey:
    """Canonical grouping key for a metering-pump position within a time window."""

    window_id: str
    beam_id: str
    pump_slot: str


@dataclass(frozen=True)
class PumpAggregateEntry:
    """Canonical high-precision reduction statistics for one metering-pump slot."""

    key: PumpChannelKey
    valid_count: int
    padding_count: int
    sentinel_count: int
    sum_weight: Decimal
    sum_centered_dp: Decimal
    sum_scaled_dp: Decimal
    sum_sq_scaled_dp: Decimal
    mean_scaled_dp: Decimal
    variance_scaled_dp: Decimal


@dataclass(frozen=True)
class BatchReductionResult:
    """Deterministic canonical reduction output invariant to permutation, chunking, and sharding."""

    batch_id: str
    rule_version: int
    total_valid_count: int
    total_padding_count: int
    total_sentinel_count: int
    total_weight: Decimal
    global_sum_centered_dp: Decimal
    global_sum_scaled_dp: Decimal
    global_sum_sq_scaled_dp: Decimal
    global_mean_scaled_dp: Decimal
    global_variance_scaled_dp: Decimal
    channels: tuple[PumpAggregateEntry, ...]
    canonical_digest: str
