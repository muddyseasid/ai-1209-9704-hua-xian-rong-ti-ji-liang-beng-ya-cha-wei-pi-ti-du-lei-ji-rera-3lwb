"""Contracts for segmented box retransmission continuation and alert publication."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Sequence

from spin_pump_reduce.pump_reconcile_log.contracts import PipelineExecutionReport
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading

_ZERO = Decimal("0")
_ONE = Decimal("1")


class SegmentReplayError(RuntimeError):
    """Base class for segmented retransmission continuation failures."""


class SegmentSessionNotFoundError(KeyError):
    """Raised when a referenced segmented box session does not exist."""


class SegmentVersionVoidedError(SegmentReplayError):
    """Raised when an in-flight segment session is voided by rollback or rule change."""


class SegmentConflictError(SegmentReplayError):
    """Raised when a retransmitted segment id carries different payload or keys clash."""


class SegmentIncompleteError(SegmentReplayError):
    """Raised when settlement is requested while declared segments are still missing."""

    def __init__(self, message: str, missing_segment_seqs: Sequence[int] = ()) -> None:
        super().__init__(message)
        self.missing_segment_seqs = tuple(int(s) for s in missing_segment_seqs)


# Publication actions -------------------------------------------------------

ACTION_HOLD = "HOLD"
ACTION_PUBLISH_EARLY = "PUBLISH_EARLY"
ACTION_PUBLISH_FINAL = "PUBLISH_FINAL"
ACTION_PUBLISH_PARTIAL = "PUBLISH_PARTIAL"
ACTION_PUBLISH_DEADLINE = "PUBLISH_DEADLINE"

PHASE_PREVIEW = "preview"
PHASE_FINAL = "final"

SESSION_OPEN = "OPEN"
SESSION_SETTLED = "SETTLED"
SESSION_VOIDED = "VOIDED"


@dataclass(frozen=True)
class PublicationPolicy:
    """Timing policy deciding when a missing-segment box emits a filter-change alert.

    The policy never changes reduction results: it only decides *when* the system
    publishes the clog verdict. Early publication is allowed only when the implicated
    replace slots already carry sufficient evidence and the box coverage passes the
    floor; otherwise the system holds and waits for retransmission, and a deadline or
    explicit partial settlement prevents waiting forever.
    """

    early_coverage: Decimal = Decimal("0.60")
    full_coverage: Decimal = Decimal("0.999")
    early_score_margin_ratio: Decimal = Decimal("1.05")
    early_min_valid_samples: int = 1
    deadline_epoch: int | None = None
    allow_deadline_publication: bool = True

    def __post_init__(self) -> None:
        if not (Decimal("0") <= self.early_coverage <= _ONE):
            raise ValueError("early_coverage must lie in [0, 1]")
        if not (Decimal("0") <= self.full_coverage <= _ONE):
            raise ValueError("full_coverage must lie in [0, 1]")
        if self.full_coverage < self.early_coverage:
            raise ValueError("full_coverage must be >= early_coverage")
        if self.early_score_margin_ratio < _ONE:
            raise ValueError("early_score_margin_ratio must be >= 1")
        if self.early_min_valid_samples < 1:
            raise ValueError("early_min_valid_samples must be >= 1")

    @classmethod
    def from_mapping(cls, data: dict[str, Any] | None) -> "PublicationPolicy":
        if not data:
            return cls()
        kwargs: dict[str, Any] = {}
        for key in (
            "early_coverage",
            "full_coverage",
            "early_score_margin_ratio",
        ):
            if key in data and data[key] is not None:
                kwargs[key] = Decimal(str(data[key]))
        if "early_min_valid_samples" in data and data["early_min_valid_samples"] is not None:
            kwargs["early_min_valid_samples"] = int(data["early_min_valid_samples"])
        if "deadline_epoch" in data and data["deadline_epoch"] is not None:
            kwargs["deadline_epoch"] = int(data["deadline_epoch"])
        if "allow_deadline_publication" in data and data["allow_deadline_publication"] is not None:
            kwargs["allow_deadline_publication"] = bool(data["allow_deadline_publication"])
        return cls(**kwargs)

    def to_dict(self) -> dict[str, Any]:
        return {
            "early_coverage": str(self.early_coverage),
            "full_coverage": str(self.full_coverage),
            "early_score_margin_ratio": str(self.early_score_margin_ratio),
            "early_min_valid_samples": self.early_min_valid_samples,
            "deadline_epoch": self.deadline_epoch,
            "allow_deadline_publication": self.allow_deadline_publication,
        }


# Backwards/naming alias for callers that think of the policy as an alert gate.
AlertPublishPolicy = PublicationPolicy


@dataclass(frozen=True)
class VerdictSnapshot:
    """Minimal verdict evidence used by the publication timing policy."""

    status: str
    replace_slots: tuple[str, ...]
    warn_slots: tuple[str, ...]
    slot_clog_scores: dict[str, Decimal] = field(default_factory=dict)
    slot_valid_counts: dict[str, int] = field(default_factory=dict)

    @classmethod
    def from_manifold(cls, decision: Any) -> "VerdictSnapshot":
        # A pump slot appears once per window channel; aggregate its window verdicts
        # by taking the strongest clog score and summing backing valid samples.
        scores: dict[str, Decimal] = {}
        counts: dict[str, int] = {}
        for verdict in decision.verdicts:
            slot_id = f"{verdict.beam_id}:{verdict.pump_slot}"
            if slot_id not in scores or verdict.clog_score > scores[slot_id]:
                scores[slot_id] = verdict.clog_score
            counts[slot_id] = counts.get(slot_id, 0) + int(verdict.valid_count)
        return cls(
            status=decision.overall_status,
            replace_slots=tuple(decision.replace_pack_slots),
            warn_slots=tuple(decision.warn_slots),
            slot_clog_scores=scores,
            slot_valid_counts=counts,
        )

    @classmethod
    def from_report(cls, report: PipelineExecutionReport) -> "VerdictSnapshot":
        return cls(
            status=report.overall_status,
            replace_slots=tuple(report.replace_pack_slots),
            warn_slots=tuple(report.warn_slots),
        )


@dataclass(frozen=True)
class PublicationDecision:
    """System decision on when (or whether) to publish the box filter-change alert."""

    action: str
    should_publish: bool
    reason: str
    phase: str
    coverage: Decimal
    segment_coverage: Decimal
    reading_coverage: Decimal | None
    missing_segment_ids: tuple[str, ...]
    missing_segment_seqs: tuple[int, ...]
    critical_slots: tuple[str, ...]
    provisional_status: str
    replace_pack_slots: tuple[str, ...]
    warn_slots: tuple[str, ...]
    completeness: Decimal
    confidence: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "should_publish": self.should_publish,
            "reason": self.reason,
            "phase": self.phase,
            "coverage": str(self.coverage),
            "segment_coverage": str(self.segment_coverage),
            "reading_coverage": None if self.reading_coverage is None else str(self.reading_coverage),
            "missing_segment_ids": list(self.missing_segment_ids),
            "missing_segment_seqs": list(self.missing_segment_seqs),
            "critical_slots": list(self.critical_slots),
            "provisional_status": self.provisional_status,
            "replace_pack_slots": list(self.replace_pack_slots),
            "warn_slots": list(self.warn_slots),
            "completeness": str(self.completeness),
            "confidence": self.confidence,
        }


@dataclass(frozen=True)
class SegmentDelivery:
    """One transported segment of a logical whole-box pressure batch.

    `segment_id` is the stable identity used for retransmission deduplication;
    `segment_seq` is the zero-based position within `total_segments`.
    """

    segment_id: str
    segment_seq: int
    readings: tuple[PumpProbeReading, ...]
    total_segments: int | None = None
    attempt: int = 1
    watermark_epoch: int | None = None
    rule_version: int | None = None
    logical_epoch: int | None = None

    def canonical_digest(self, intake: Any | None = None) -> str:
        service = intake
        if service is None:
            from spin_pump_reduce.spinneret_intake.service import SpinneretIntakeService

            service = SpinneretIntakeService()
        return service.compute_payload_digest(self.readings)


@dataclass(frozen=True)
class SegmentAck:
    """Acknowledgement and coverage state after accepting one segment delivery."""

    session_id: str
    segment_id: str
    segment_seq: int
    accepted: bool
    duplicate_segment: bool
    new_reading_count: int
    duplicate_reading_count: int
    segment_reading_count: int
    unique_reading_count: int
    received_segment_count: int
    expected_segment_count: int | None
    segment_coverage: Decimal
    missing_segment_seqs: tuple[int, ...]
    future_held_count: int
    session_status: str
    publication: PublicationDecision | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "segment_id": self.segment_id,
            "segment_seq": self.segment_seq,
            "accepted": self.accepted,
            "duplicate_segment": self.duplicate_segment,
            "new_reading_count": self.new_reading_count,
            "duplicate_reading_count": self.duplicate_reading_count,
            "segment_reading_count": self.segment_reading_count,
            "unique_reading_count": self.unique_reading_count,
            "received_segment_count": self.received_segment_count,
            "expected_segment_count": self.expected_segment_count,
            "segment_coverage": str(self.segment_coverage),
            "missing_segment_seqs": list(self.missing_segment_seqs),
            "future_held_count": self.future_held_count,
            "session_status": self.session_status,
            "publication": self.publication.to_dict() if self.publication is not None else None,
        }


@dataclass(frozen=True)
class AlertRecord:
    """An alert publication actually emitted by the timing policy."""

    alert_id: str
    session_id: str
    phase: str
    action: str
    status: str
    slots: tuple[str, ...]
    coverage: Decimal
    reason: str
    dedup_key: str
    emitted_at_iso: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "session_id": self.session_id,
            "phase": self.phase,
            "action": self.action,
            "status": self.status,
            "slots": list(self.slots),
            "coverage": str(self.coverage),
            "reason": self.reason,
            "dedup_key": self.dedup_key,
            "emitted_at_iso": self.emitted_at_iso,
        }


@dataclass(frozen=True)
class AlertDispatchResult:
    """Result of an evaluate-alert call, including any newly emitted alert."""

    decision: PublicationDecision
    alert: AlertRecord | None = None
    duplicate_alert: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision.to_dict(),
            "alert": self.alert.to_dict() if self.alert is not None else None,
            "duplicate_alert": self.duplicate_alert,
        }


@dataclass(frozen=True)
class SegmentSettlement:
    """Authoritative whole-box-equivalent result after a segmented session closes."""

    session_id: str
    box_batch_id: str
    report: PipelineExecutionReport
    publication: PublicationDecision
    received_segment_count: int
    expected_segment_count: int | None
    retransmitted_segment_count: int
    empty_segment_count: int
    unique_reading_count: int
    duplicate_reading_count: int
    missing_segment_seqs: tuple[int, ...]
    settled_at_iso: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "box_batch_id": self.box_batch_id,
            "report": self.report.to_dict(),
            "publication": self.publication.to_dict(),
            "received_segment_count": self.received_segment_count,
            "expected_segment_count": self.expected_segment_count,
            "retransmitted_segment_count": self.retransmitted_segment_count,
            "empty_segment_count": self.empty_segment_count,
            "unique_reading_count": self.unique_reading_count,
            "duplicate_reading_count": self.duplicate_reading_count,
            "missing_segment_seqs": list(self.missing_segment_seqs),
            "settled_at_iso": self.settled_at_iso,
        }


@dataclass(frozen=True)
class ContinuationPerf:
    """Paired direct-whole-box vs segmented-continuation cost at thousand-pump scale."""

    pumps: int
    segment_count: int
    direct_elapsed_ms: float
    direct_peak_kib: float
    segmented_elapsed_ms: float
    segmented_peak_kib: float
    time_ratio: float
    memory_ratio: float
    within_two_x: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "pumps": self.pumps,
            "segment_count": self.segment_count,
            "direct_elapsed_ms": round(self.direct_elapsed_ms, 3),
            "direct_peak_kib": round(self.direct_peak_kib, 2),
            "segmented_elapsed_ms": round(self.segmented_elapsed_ms, 3),
            "segmented_peak_kib": round(self.segmented_peak_kib, 2),
            "time_ratio": round(self.time_ratio, 3),
            "memory_ratio": round(self.memory_ratio, 3),
            "within_two_x": self.within_two_x,
            "limit_ratio": 2.0,
        }


@dataclass(frozen=True)
class SegmentScenarioCheck:
    """One named segmented-replay acceptance check."""

    name: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail}


@dataclass(frozen=True)
class SegmentReplayReport:
    """End-to-end verification of the segmented retransmission narrative."""

    all_passed: bool
    parity_equal: bool
    weights_equal: bool
    verdict_equal: bool
    digest_equal: bool
    scenarios: tuple[SegmentScenarioCheck, ...]
    policy_timeline: tuple[PublicationDecision, ...]
    perf: ContinuationPerf | None
    rollback_voided_session_ids: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "command": "segment-replay",
            "all_passed": self.all_passed,
            "parity_equal": self.parity_equal,
            "weights_equal": self.weights_equal,
            "verdict_equal": self.verdict_equal,
            "digest_equal": self.digest_equal,
            "scenarios": [s.to_dict() for s in self.scenarios],
            "policy_timeline": [d.to_dict() for d in self.policy_timeline],
            "perf": self.perf.to_dict() if self.perf is not None else None,
            "rollback_voided_session_ids": list(self.rollback_voided_session_ids),
        }
