"""Contracts for end-to-end batch parity reconciliation and audit reporting."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


class ReconciliationMismatchError(RuntimeError):
    """Raised when pre-reduction and post-reduction weighted mass parity diverges."""


@dataclass(frozen=True)
class BatchParitySummary:
    """Numeric conservation and isolation metrics for a reconciled spinning batch."""

    batch_id: str
    rule_version: int
    total_received: int
    accepted_count: int
    valid_count: int
    padding_zeroed_count: int
    sentinel_isolated_count: int
    deferred_future_count: int
    pre_post_scaled_diff: Decimal
    pre_post_centered_diff: Decimal
    parity_passed: bool
    canonical_digest: str


@dataclass(frozen=True)
class PipelineExecutionReport:
    """Full end-to-end execution result returned by PumpReconcileService."""

    batch_id: str
    rule_version: int
    step_index: int
    replayed: bool
    overall_status: str
    replace_pack_slots: tuple[str, ...]
    warn_slots: tuple[str, ...]
    quarantined_slots: tuple[str, ...]
    parity: BatchParitySummary
    weights_json: str
    effective_lr: str
    was_clipped: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "rule_version": self.rule_version,
            "step_index": self.step_index,
            "replayed": self.replayed,
            "overall_status": self.overall_status,
            "replace_pack_slots": list(self.replace_pack_slots),
            "warn_slots": list(self.warn_slots),
            "quarantined_slots": list(self.quarantined_slots),
            "weights_json": self.weights_json,
            "effective_lr": self.effective_lr,
            "was_clipped": self.was_clipped,
            "parity": {
                "total_received": self.parity.total_received,
                "accepted_count": self.parity.accepted_count,
                "valid_count": self.parity.valid_count,
                "padding_zeroed_count": self.parity.padding_zeroed_count,
                "sentinel_isolated_count": self.parity.sentinel_isolated_count,
                "deferred_future_count": self.parity.deferred_future_count,
                "pre_post_scaled_diff": str(self.parity.pre_post_scaled_diff),
                "pre_post_centered_diff": str(self.parity.pre_post_centered_diff),
                "parity_passed": self.parity.parity_passed,
                "canonical_digest": self.parity.canonical_digest,
            },
        }
