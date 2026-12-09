"""Coverage-aware publication timing for box filter-change alerts.

The policy answers the operational question in the requirement: with some segments
still missing, should the system publish a filter-change alert now (risking a false
pack change on partial evidence) or hold (risking missed maintenance while waiting
for every segment)?

It is a pure, deterministic decision function over coverage metrics and the current
clog verdict. It never touches reduction or accounting: the booked parameters and the
authoritative verdict are always produced by the whole-box-equivalent settlement path.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Sequence

from spin_pump_reduce.segment_replay.contracts import (
    ACTION_HOLD,
    ACTION_PUBLISH_DEADLINE,
    ACTION_PUBLISH_EARLY,
    ACTION_PUBLISH_FINAL,
    ACTION_PUBLISH_PARTIAL,
    PHASE_FINAL,
    PublicationDecision,
    PublicationPolicy,
    VerdictSnapshot,
)

_ZERO = Decimal("0")
_ONE = Decimal("1")

REASON_NO_REPLACE_SIGNAL = "no_replace_signal_yet"
REASON_WARN_ONLY = "warn_watch_only_awaiting_full_settlement"
REASON_COVERAGE_BELOW_FLOOR = "coverage_below_early_floor"
REASON_CRITICAL_EVIDENCE_INSUFFICIENT = "critical_slot_evidence_insufficient"
REASON_CRITICAL_EVIDENCE_COMPLETE = "critical_slot_evidence_complete_early_publish"
REASON_ALL_SEGMENTS_SETTLED = "all_segments_reconciled_final_verdict"
REASON_SETTLED_WITH_MISSING = "settled_with_missing_segments_partial_verdict"
REASON_DEADLINE_REACHED = "publication_deadline_reached_partial_evidence"
REASON_DEADLINE_DISABLED_HOLD = "deadline_reached_but_deadline_publication_disabled"


def overall_coverage(segment_coverage: Decimal, reading_coverage: Decimal | None) -> Decimal:
    """Combine segment-level and reading-level coverage into one conservative ratio."""
    if reading_coverage is None:
        return segment_coverage
    return min(segment_coverage, reading_coverage)


def _confidence_for(coverage: Decimal, *, strong_evidence: bool) -> str:
    if coverage >= Decimal("0.999") and strong_evidence:
        return "HIGH"
    if coverage >= Decimal("0.5") and strong_evidence:
        return "MEDIUM"
    return "LOW"


def _critical_evidence_ready(
    verdict: VerdictSnapshot,
    policy: PublicationPolicy,
    replace_threshold: Decimal,
) -> tuple[bool, tuple[str, ...]]:
    """Check every implicated REPLACE slot has enough samples and score margin."""
    ready_slots: list[str] = []
    threshold = replace_threshold * policy.early_score_margin_ratio
    for slot in verdict.replace_slots:
        score = verdict.slot_clog_scores.get(slot)
        valid_count = verdict.slot_valid_counts.get(slot, 0)
        if score is None or valid_count < policy.early_min_valid_samples:
            return False, ()
        if score < threshold:
            return False, ()
        ready_slots.append(slot)
    return bool(verdict.replace_slots) and len(ready_slots) == len(verdict.replace_slots), tuple(
        sorted(verdict.replace_slots)
    )


def decide_publication(
    policy: PublicationPolicy,
    *,
    phase: str,
    segment_coverage: Decimal,
    reading_coverage: Decimal | None,
    missing_segment_ids: Sequence[str],
    missing_segment_seqs: Sequence[int],
    verdict: VerdictSnapshot | None,
    replace_threshold: Decimal,
    now_epoch: int | None = None,
    deadline_epoch: int | None = None,
    partial_settlement: bool = False,
) -> PublicationDecision:
    """Return the deterministic publish/hold decision for the current session state."""
    missing_ids = tuple(str(x) for x in missing_segment_ids)
    missing_seqs = tuple(int(x) for x in missing_segment_seqs)
    coverage = overall_coverage(segment_coverage, reading_coverage)
    critical = tuple(verdict.replace_slots) if verdict is not None else ()
    status = verdict.status if verdict is not None else "UNKNOWN"
    replace_slots = tuple(verdict.replace_slots) if verdict is not None else ()
    warn_slots = tuple(verdict.warn_slots) if verdict is not None else ()
    deadline = deadline_epoch if deadline_epoch is not None else policy.deadline_epoch
    deadline_reached = (
        deadline is not None and now_epoch is not None and int(now_epoch) >= int(deadline)
    )

    if phase == PHASE_FINAL:
        if partial_settlement or missing_seqs:
            action = ACTION_PUBLISH_PARTIAL
            reason = REASON_SETTLED_WITH_MISSING
            should_publish = True
            completeness = coverage
            confidence = _confidence_for(coverage, strong_evidence=bool(replace_slots))
        else:
            action = ACTION_PUBLISH_FINAL
            reason = REASON_ALL_SEGMENTS_SETTLED
            should_publish = True
            completeness = _ONE
            confidence = "HIGH"
        return PublicationDecision(
            action=action,
            should_publish=should_publish,
            reason=reason,
            phase=phase,
            coverage=coverage,
            segment_coverage=segment_coverage,
            reading_coverage=reading_coverage,
            missing_segment_ids=missing_ids,
            missing_segment_seqs=missing_seqs,
            critical_slots=critical,
            provisional_status=status,
            replace_pack_slots=replace_slots,
            warn_slots=warn_slots,
            completeness=completeness,
            confidence=confidence,
        )

    # Preview phase ---------------------------------------------------------
    if deadline_reached:
        if policy.allow_deadline_publication:
            return PublicationDecision(
                action=ACTION_PUBLISH_DEADLINE,
                should_publish=True,
                reason=REASON_DEADLINE_REACHED,
                phase=phase,
                coverage=coverage,
                segment_coverage=segment_coverage,
                reading_coverage=reading_coverage,
                missing_segment_ids=missing_ids,
                missing_segment_seqs=missing_seqs,
                critical_slots=critical,
                provisional_status=status,
                replace_pack_slots=replace_slots,
                warn_slots=warn_slots,
                completeness=coverage,
                confidence=_confidence_for(coverage, strong_evidence=bool(replace_slots)),
            )
        return _hold(
            reason=REASON_DEADLINE_DISABLED_HOLD,
            phase=phase,
            coverage=coverage,
            segment_coverage=segment_coverage,
            reading_coverage=reading_coverage,
            missing_ids=missing_ids,
            missing_seqs=missing_seqs,
            critical=critical,
            status=status,
            replace_slots=replace_slots,
            warn_slots=warn_slots,
        )

    if replace_slots:
        evidence_ready, ready_slots = _critical_evidence_ready(verdict, policy, replace_threshold)  # type: ignore[arg-type]
        if not evidence_ready:
            return _hold(
                reason=REASON_CRITICAL_EVIDENCE_INSUFFICIENT,
                phase=phase,
                coverage=coverage,
                segment_coverage=segment_coverage,
                reading_coverage=reading_coverage,
                missing_ids=missing_ids,
                missing_seqs=missing_seqs,
                critical=ready_slots or critical,
                status=status,
                replace_slots=replace_slots,
                warn_slots=warn_slots,
            )
        if coverage < policy.early_coverage:
            return _hold(
                reason=REASON_COVERAGE_BELOW_FLOOR,
                phase=phase,
                coverage=coverage,
                segment_coverage=segment_coverage,
                reading_coverage=reading_coverage,
                missing_ids=missing_ids,
                missing_seqs=missing_seqs,
                critical=critical,
                status=status,
                replace_slots=replace_slots,
                warn_slots=warn_slots,
            )
        return PublicationDecision(
            action=ACTION_PUBLISH_EARLY,
            should_publish=True,
            reason=REASON_CRITICAL_EVIDENCE_COMPLETE,
            phase=phase,
            coverage=coverage,
            segment_coverage=segment_coverage,
            reading_coverage=reading_coverage,
            missing_segment_ids=missing_ids,
            missing_segment_seqs=missing_seqs,
            critical_slots=critical,
            provisional_status=status,
            replace_pack_slots=replace_slots,
            warn_slots=warn_slots,
            completeness=coverage,
            confidence=_confidence_for(coverage, strong_evidence=True),
        )

    if warn_slots:
        reason = REASON_WARN_ONLY
    else:
        reason = REASON_NO_REPLACE_SIGNAL
    return _hold(
        reason=reason,
        phase=phase,
        coverage=coverage,
        segment_coverage=segment_coverage,
        reading_coverage=reading_coverage,
        missing_ids=missing_ids,
        missing_seqs=missing_seqs,
        critical=critical,
        status=status,
        replace_slots=replace_slots,
        warn_slots=warn_slots,
    )


def _hold(
    *,
    reason: str,
    phase: str,
    coverage: Decimal,
    segment_coverage: Decimal,
    reading_coverage: Decimal | None,
    missing_ids: tuple[str, ...],
    missing_seqs: tuple[int, ...],
    critical: tuple[str, ...],
    status: str,
    replace_slots: tuple[str, ...],
    warn_slots: tuple[str, ...],
) -> PublicationDecision:
    return PublicationDecision(
        action=ACTION_HOLD,
        should_publish=False,
        reason=reason,
        phase=phase,
        coverage=coverage,
        segment_coverage=segment_coverage,
        reading_coverage=reading_coverage,
        missing_segment_ids=missing_ids,
        missing_segment_seqs=missing_seqs,
        critical_slots=critical,
        provisional_status=status,
        replace_pack_slots=replace_slots,
        warn_slots=warn_slots,
        completeness=coverage,
        confidence="LOW",
    )
