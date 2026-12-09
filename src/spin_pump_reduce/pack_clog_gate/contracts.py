"""Contracts for filter-pack replacement arbitration and outlier pump quarantine."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


class ClogGateVersionError(RuntimeError):
    """Raised when pack-clog arbitration is attempted against a stale or frozen rule version."""


@dataclass(frozen=True)
class PumpClogVerdict:
    """Arbitration verdict for a single metering-pump position in a manifold window."""

    window_id: str
    beam_id: str
    pump_slot: str
    action: str
    clog_score: Decimal
    downweight_factor: Decimal
    deviation_z: Decimal
    valid_count: int
    reason: str


@dataclass(frozen=True)
class ManifoldDecision:
    """Aggregate manifold decision summarizing pack replacement and quarantined slots."""

    batch_id: str
    rule_version: int
    overall_status: str
    replace_pack_slots: tuple[str, ...]
    warn_slots: tuple[str, ...]
    quarantined_slots: tuple[str, ...]
    verdicts: tuple[PumpClogVerdict, ...]

    def to_summary_dict(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "rule_version": self.rule_version,
            "overall_status": self.overall_status,
            "replace_pack_slots": list(self.replace_pack_slots),
            "warn_slots": list(self.warn_slots),
            "quarantined_slots": list(self.quarantined_slots),
            "verdict_count": len(self.verdicts),
        }
