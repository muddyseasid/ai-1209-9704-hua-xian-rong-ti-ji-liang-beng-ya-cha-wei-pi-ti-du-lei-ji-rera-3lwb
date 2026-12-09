"""Fault-tolerant segmented box sessions with whole-box-equivalent settlement.

A logical spinning-box batch may arrive as many segments over a flaky link. This
coordinator collects segments keyed by stable ``segment_id`` and observations keyed
by ``sample_id`` so that out-of-order delivery, retransmissions, empty segments and
overlapping reads are collapsed to exactly the same canonical observation set as a
single whole-box direct submission.

At settlement the deduplicated union is handed to :class:`PumpReconcileService`
(the exact direct path), so booked decay weights, checkpoints, audit events and the
clog verdict are strictly identical to the whole-box direct report.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Sequence

from spin_pump_reduce.melt_scale_guard.service import MeltScaleGuard
from spin_pump_reduce.pack_clog_gate.service import PackClogGate
from spin_pump_reduce.pump_decimal_agg.service import PumpDecimalAggregator
from spin_pump_reduce.pump_reconcile_log.contracts import PipelineExecutionReport
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.segment_replay.contracts import (
    PHASE_FINAL,
    PHASE_PREVIEW,
    SESSION_OPEN,
    SESSION_SETTLED,
    SESSION_VOIDED,
    AlertDispatchResult,
    AlertRecord,
    PublicationDecision,
    PublicationPolicy,
    SegmentAck,
    SegmentConflictError,
    SegmentDelivery,
    SegmentIncompleteError,
    SegmentReplayError,
    SegmentSessionNotFoundError,
    SegmentSettlement,
    SegmentVersionVoidedError,
    VerdictSnapshot,
)
from spin_pump_reduce.segment_replay.publication import decide_publication
from spin_pump_reduce.spin_version_store.contracts import RollbackReceipt
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading
from spin_pump_reduce.spinneret_intake.service import SpinneretIntakeService


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class BoxSegmentSession:
    """Mutable in-flight state of one logical whole-box batch."""

    session_id: str
    box_batch_id: str
    idempotency_key: str
    policy: PublicationPolicy
    micro_batch_size: int
    rule_version: int
    expected_segment_count: int | None = None
    expected_reading_count: int | None = None
    expected_segment_ids: tuple[str, ...] | None = None
    expected_channels: frozenset[str] | None = None
    watermark_epoch: int | None = None
    status: str = SESSION_OPEN
    void_reason: str | None = None
    created_at_iso: str = field(default_factory=_utc_now)
    segments: dict[str, SegmentDelivery] = field(default_factory=dict)
    seq_to_segment_id: dict[int, str] = field(default_factory=dict)
    readings: dict[str, PumpProbeReading] = field(default_factory=dict)
    retransmitted_segment_count: int = 0
    empty_segment_count: int = 0
    duplicate_reading_count: int = 0
    alert_records: list[AlertRecord] = field(default_factory=list)
    settlement: SegmentSettlement | None = None

    def received_segment_seqs(self) -> tuple[int, ...]:
        return tuple(sorted(d.segment_seq for d in self.segments.values()))

    def missing_segment_seqs(self) -> tuple[int, ...]:
        if self.expected_segment_count is None:
            return ()
        received = set(self.seq_to_segment_id)
        return tuple(seq for seq in range(self.expected_segment_count) if seq not in received)

    def missing_segment_ids(self) -> tuple[str, ...]:
        if self.expected_segment_ids is not None:
            received_ids = set(self.segments)
            return tuple(sid for sid in self.expected_segment_ids if sid not in received_ids)
        return ()

    def segment_coverage(self) -> Decimal:
        if not self.expected_segment_count:
            return Decimal("1")
        return Decimal(len(self.segments)) / Decimal(self.expected_segment_count)

    def reading_coverage(self) -> Decimal | None:
        if not self.expected_reading_count:
            return None
        return Decimal(len(self.readings)) / Decimal(self.expected_reading_count)

    def future_held_count(self) -> int:
        if self.watermark_epoch is None:
            return 0
        return sum(1 for r in self.readings.values() if r.window_epoch > self.watermark_epoch)

    def snapshot(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "box_batch_id": self.box_batch_id,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "void_reason": self.void_reason,
            "rule_version": self.rule_version,
            "micro_batch_size": self.micro_batch_size,
            "expected_segment_count": self.expected_segment_count,
            "received_segment_count": len(self.segments),
            "expected_reading_count": self.expected_reading_count,
            "unique_reading_count": len(self.readings),
            "duplicate_reading_count": self.duplicate_reading_count,
            "retransmitted_segment_count": self.retransmitted_segment_count,
            "empty_segment_count": self.empty_segment_count,
            "segment_coverage": str(self.segment_coverage()),
            "reading_coverage": (
                None if self.reading_coverage() is None else str(self.reading_coverage())
            ),
            "missing_segment_seqs": list(self.missing_segment_seqs()),
            "missing_segment_ids": list(self.missing_segment_ids()),
            "future_held_count": self.future_held_count(),
            "watermark_epoch": self.watermark_epoch,
            "created_at_iso": self.created_at_iso,
            "settled": self.settlement is not None,
        }


class SegmentReplayCoordinator:
    """Coordinates segmented delivery, dedup, publication timing, and settlement."""

    def __init__(
        self,
        reconcile: PumpReconcileService,
        policy: PublicationPolicy | dict[str, Any] | None = None,
    ) -> None:
        self._reconcile = reconcile
        self._store = reconcile.store
        self._span = int(getattr(reconcile._intake, "window_span_sec", 60))
        self._intake = SpinneretIntakeService(window_span_sec=self._span)
        if policy is None:
            self._policy = PublicationPolicy()
        elif isinstance(policy, PublicationPolicy):
            self._policy = policy
        else:
            self._policy = PublicationPolicy.from_mapping(policy)
        self._sessions: dict[str, BoxSegmentSession] = {}
        self._alerts: list[AlertRecord] = []
        self._lock = threading.RLock()
        self._alert_seq = 0

    @property
    def reconcile(self) -> PumpReconcileService:
        return self._reconcile

    @property
    def store(self) -> Any:
        return self._store

    @property
    def policy(self) -> PublicationPolicy:
        return self._policy

    @property
    def intake(self) -> SpinneretIntakeService:
        return self._intake

    # -- session lifecycle --------------------------------------------------

    def open_session(
        self,
        *,
        box_batch_id: str,
        idempotency_key: str,
        session_id: str | None = None,
        policy: PublicationPolicy | dict[str, Any] | None = None,
        expected_segment_count: int | None = None,
        expected_reading_count: int | None = None,
        expected_segment_ids: Sequence[str] | None = None,
        expected_channels: Sequence[str] | None = None,
        rule_version: int | None = None,
        micro_batch_size: int = 8,
        watermark_epoch: int | None = None,
    ) -> BoxSegmentSession:
        clean_box = str(box_batch_id).strip()
        clean_key = str(idempotency_key).strip()
        if not clean_box or not clean_key:
            raise SegmentReplayError("box_batch_id and idempotency_key are required")
        if micro_batch_size <= 0:
            raise SegmentReplayError("micro_batch_size must be positive")
        sid = str(session_id).strip() if session_id else f"box-session:{clean_box}"
        with self._lock:
            if sid in self._sessions:
                raise SegmentConflictError(f"segment session {sid} already exists")
            active = self._store.get_active_rule()
            pinned = active.version if rule_version is None else int(rule_version)
            # A session may only pin a rule version that currently exists/active
            # at opening; explicit stale versions are rejected immediately.
            if pinned != active.version:
                self._store.assert_batch_allowed(clean_box, pinned)  # raises frozen/stale
            resolved_policy = self._resolve_policy(policy)
            sess = BoxSegmentSession(
                session_id=sid,
                box_batch_id=clean_box,
                idempotency_key=clean_key,
                policy=resolved_policy,
                micro_batch_size=int(micro_batch_size),
                rule_version=pinned,
                expected_segment_count=(
                    None if expected_segment_count is None else int(expected_segment_count)
                ),
                expected_reading_count=(
                    None if expected_reading_count is None else int(expected_reading_count)
                ),
                expected_segment_ids=(
                    tuple(str(x) for x in expected_segment_ids)
                    if expected_segment_ids is not None
                    else None
                ),
                expected_channels=(
                    frozenset(str(x) for x in expected_channels)
                    if expected_channels is not None
                    else None
                ),
                watermark_epoch=(None if watermark_epoch is None else int(watermark_epoch)),
            )
            self._sessions[sid] = sess
            self._store.append_audit_event(
                "SEGMENT_SESSION_OPENED",
                pinned,
                clean_box,
                {
                    "session_id": sid,
                    "expected_segment_count": sess.expected_segment_count,
                    "rule_version": pinned,
                },
            )
            return sess

    def get_session(self, session_id: str) -> BoxSegmentSession:
        with self._lock:
            sess = self._sessions.get(str(session_id))
            if sess is None:
                raise SegmentSessionNotFoundError(session_id)
            return sess

    def list_sessions(self) -> tuple[BoxSegmentSession, ...]:
        with self._lock:
            return tuple(self._sessions.values())

    def alert_records(self, session_id: str | None = None) -> tuple[AlertRecord, ...]:
        with self._lock:
            if session_id is None:
                return tuple(self._alerts)
            return tuple(a for a in self._alerts if a.session_id == str(session_id))

    # -- segment ingestion --------------------------------------------------

    def coerce_delivery(
        self, delivery: SegmentDelivery | dict[str, Any]
    ) -> SegmentDelivery:
        if isinstance(delivery, SegmentDelivery):
            return delivery
        if not isinstance(delivery, dict):
            raise SegmentReplayError(f"unsupported segment delivery type: {type(delivery).__name__}")
        segment_id = str(delivery.get("segment_id", "")).strip()
        seq = int(delivery.get("segment_seq", 0))
        raw_readings = delivery.get("readings", [])
        if not isinstance(raw_readings, list):
            raise SegmentReplayError("segment readings must be a list")
        readings = tuple(
            self._intake.parse_reading(item, idx) for idx, item in enumerate(raw_readings)
        )
        total = delivery.get("total_segments")
        return SegmentDelivery(
            segment_id=segment_id or f"seg-{seq:04d}",
            segment_seq=seq,
            readings=readings,
            total_segments=None if total is None else int(total),
            attempt=int(delivery.get("attempt", 1)),
            watermark_epoch=(
                None
                if delivery.get("watermark_epoch") is None
                else int(delivery["watermark_epoch"])
            ),
            rule_version=(
                None if delivery.get("rule_version") is None else int(delivery["rule_version"])
            ),
            logical_epoch=(
                None if delivery.get("logical_epoch") is None else int(delivery["logical_epoch"])
            ),
        )

    def submit_segment(
        self, session_id: str, delivery: SegmentDelivery | dict[str, Any]
    ) -> SegmentAck:
        with self._lock:
            sess = self.get_session(session_id)
            if sess.status == SESSION_VOIDED:
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} was voided: {sess.void_reason}"
                )
            if sess.status == SESSION_SETTLED:
                raise SegmentConflictError(
                    f"session {sess.session_id} is already settled; no further segments accepted"
                )

            segment = self.coerce_delivery(delivery)
            if not segment.segment_id:
                raise SegmentReplayError("segment_id must be non-empty")
            if segment.segment_seq < 0:
                raise SegmentReplayError("segment_seq must be non-negative")

            active = self._store.get_active_rule()
            if sess.rule_version != active.version:
                self._void_session(
                    sess,
                    f"active rule is v{active.version} but session is pinned to v{sess.rule_version}",
                )
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} pinned to stale rule v{sess.rule_version}; "
                    f"active is v{active.version}; in-flight segments voided"
                )
            if segment.rule_version is not None and segment.rule_version != sess.rule_version:
                raise SegmentConflictError(
                    f"segment {segment.segment_id} carries rule v{segment.rule_version} "
                    f"but session {sess.session_id} is pinned to v{sess.rule_version}"
                )

            if segment.total_segments is not None:
                if sess.expected_segment_count is None:
                    sess.expected_segment_count = segment.total_segments
                elif sess.expected_segment_count != segment.total_segments:
                    raise SegmentConflictError(
                        f"total_segments mismatch for session {sess.session_id}: "
                        f"{sess.expected_segment_count} vs {segment.total_segments}"
                    )

            existing = sess.segments.get(segment.segment_id)
            if existing is not None:
                if existing.canonical_digest(self._intake) != segment.canonical_digest(self._intake):
                    raise SegmentConflictError(
                        f"segment_id {segment.segment_id} retransmitted with different payload"
                    )
                # Exact retransmission: idempotent acknowledgement, zero double counting.
                overlap = sum(1 for r in segment.readings if r.sample_id in sess.readings)
                sess.retransmitted_segment_count += 1
                ack = self._build_ack(sess, segment, duplicate=True, duplicate_readings=overlap)
                return ack

            seq_owner = sess.seq_to_segment_id.get(segment.segment_seq)
            if seq_owner is not None and seq_owner != segment.segment_id:
                raise SegmentConflictError(
                    f"segment_seq {segment.segment_seq} already owned by {seq_owner}"
                )

            sess.segments[segment.segment_id] = segment
            sess.seq_to_segment_id[segment.segment_seq] = segment.segment_id
            if len(segment.readings) == 0:
                sess.empty_segment_count += 1

            new_count = 0
            dup_count = 0
            for reading in segment.readings:
                prior = sess.readings.get(reading.sample_id)
                if prior is not None:
                    if prior != reading:
                        raise SegmentConflictError(
                            f"sample_id {reading.sample_id} appears with conflicting payload "
                            f"in segment {segment.segment_id}"
                        )
                    dup_count += 1
                    sess.duplicate_reading_count += 1
                    continue
                sess.readings[reading.sample_id] = reading
                new_count += 1

            if segment.watermark_epoch is not None:
                if sess.watermark_epoch is None or segment.watermark_epoch > sess.watermark_epoch:
                    sess.watermark_epoch = segment.watermark_epoch

            return self._build_ack(
                sess,
                segment,
                duplicate=False,
                new_readings=new_count,
                duplicate_readings=dup_count,
            )

    def advance_watermark(self, session_id: str, watermark_epoch: int) -> int:
        with self._lock:
            sess = self.get_session(session_id)
            if sess.status == SESSION_VOIDED:
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} was voided: {sess.void_reason}"
                )
            watermark = int(watermark_epoch)
            if watermark < 0:
                raise SegmentReplayError("watermark_epoch must be non-negative")
            if sess.watermark_epoch is None or watermark > sess.watermark_epoch:
                sess.watermark_epoch = watermark
            return sess.future_held_count()

    # -- publication timing -------------------------------------------------

    def _preview_verdict(self, sess: BoxSegmentSession) -> VerdictSnapshot:
        active = self._store.get_active_rule()
        if active.version != sess.rule_version:
            self._void_session(
                sess,
                f"active rule moved to v{active.version} before preview",
            )
            raise SegmentVersionVoidedError(
                f"session {sess.session_id} pinned to stale rule v{sess.rule_version}"
            )
        watermark = sess.watermark_epoch
        admissible = [
            r for r in sess.readings.values() if watermark is None or r.window_epoch <= watermark
        ]
        guard = MeltScaleGuard(version_store=self._store, window_span_sec=self._span)
        aggregator = PumpDecimalAggregator(version_store=self._store)
        gate = PackClogGate(version_store=self._store)
        guarded = guard.guard_batch(
            admissible,
            batch_id=sess.box_batch_id,
            rule_version=active.version,
            rule=active,
        )
        reduction = aggregator.reduce_samples(
            guarded.samples,
            batch_id=sess.box_batch_id,
            rule_version=active.version,
        )
        decision = gate.evaluate(
            reduction,
            self._reconcile.scheduler.weights,
            rule=active,
        )
        return VerdictSnapshot.from_manifold(decision)

    def preview_publication(
        self,
        session_id: str,
        *,
        now_epoch: int | None = None,
        policy: PublicationPolicy | dict[str, Any] | None = None,
    ) -> PublicationDecision:
        with self._lock:
            sess = self.get_session(session_id)
            if sess.status == SESSION_VOIDED:
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} was voided: {sess.void_reason}"
                )
            verdict = self._preview_verdict(sess)
            active = self._store.get_active_rule()
            resolved_policy = sess.policy if policy is None else self._resolve_policy(policy)
            return decide_publication(
                resolved_policy,
                phase=PHASE_PREVIEW,
                segment_coverage=sess.segment_coverage(),
                reading_coverage=sess.reading_coverage(),
                missing_segment_ids=sess.missing_segment_ids(),
                missing_segment_seqs=sess.missing_segment_seqs(),
                verdict=verdict,
                replace_threshold=active.replace_pack_dp_z,
                now_epoch=now_epoch,
            )

    def evaluate_alert(
        self,
        session_id: str,
        *,
        now_epoch: int | None = None,
        policy: PublicationPolicy | dict[str, Any] | None = None,
    ) -> AlertDispatchResult:
        with self._lock:
            decision = self.preview_publication(
                session_id, now_epoch=now_epoch, policy=policy
            )
            sess = self.get_session(session_id)
            if not decision.should_publish:
                return AlertDispatchResult(decision=decision, alert=None, duplicate_alert=False)
            dedup_key = (
                f"{sess.session_id}:{decision.action}:"
                f"{','.join(decision.replace_pack_slots)}:{','.join(decision.warn_slots)}"
            )
            for existing in sess.alert_records:
                if existing.dedup_key == dedup_key:
                    return AlertDispatchResult(
                        decision=decision, alert=existing, duplicate_alert=True
                    )
            self._alert_seq += 1
            record = AlertRecord(
                alert_id=f"ALERT-{self._alert_seq:05d}",
                session_id=sess.session_id,
                phase=decision.phase,
                action=decision.action,
                status=decision.provisional_status,
                slots=tuple(decision.replace_pack_slots),
                coverage=decision.coverage,
                reason=decision.reason,
                dedup_key=dedup_key,
                emitted_at_iso=_utc_now(),
            )
            sess.alert_records.append(record)
            self._alerts.append(record)
            self._store.append_audit_event(
                "ALERT_PUBLISHED",
                sess.rule_version,
                sess.box_batch_id,
                {
                    "alert_id": record.alert_id,
                    "action": record.action,
                    "status": record.status,
                    "slots": list(record.slots),
                    "coverage": str(record.coverage),
                    "reason": record.reason,
                },
            )
            return AlertDispatchResult(decision=decision, alert=record, duplicate_alert=False)

    # -- settlement ---------------------------------------------------------

    def complete_session(
        self,
        session_id: str,
        *,
        watermark_epoch: int | None = None,
        force: bool = False,
        idempotency_key: str | None = None,
    ) -> SegmentSettlement:
        with self._lock:
            sess = self.get_session(session_id)
            if sess.status == SESSION_SETTLED and sess.settlement is not None:
                return sess.settlement
            if sess.status == SESSION_VOIDED:
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} was voided: {sess.void_reason}"
                )

            active = self._store.get_active_rule()
            if active.version != sess.rule_version:
                self._void_session(
                    sess,
                    f"active rule v{active.version} differs from pinned v{sess.rule_version} at settlement",
                )
                raise SegmentVersionVoidedError(
                    f"session {sess.session_id} pinned to stale rule v{sess.rule_version}; "
                    "old in-flight segments are voided after version rollback/change"
                )

            missing = sess.missing_segment_seqs()
            if missing and not force:
                raise SegmentIncompleteError(
                    f"session {sess.session_id} still missing segments {list(missing)}; "
                    "submit them or pass force=True to settle on available evidence",
                    missing_segment_seqs=missing,
                )

            if watermark_epoch is not None:
                sess.watermark_epoch = int(watermark_epoch)
            final_watermark = sess.watermark_epoch

            union_readings = list(sess.readings.values())
            report: PipelineExecutionReport = self._reconcile.process_batch(
                batch_id=sess.box_batch_id,
                raw_readings=union_readings,
                idempotency_key=idempotency_key or sess.idempotency_key,
                micro_batch_size=sess.micro_batch_size,
                current_watermark_epoch=final_watermark,
                rule_version=sess.rule_version,
            )

            verdict = VerdictSnapshot.from_report(report)
            # Partial publication is driven by actual gaps; `force` only bypasses the
            # refusal to settle while segments are missing.
            partial = bool(missing)
            decision = decide_publication(
                sess.policy,
                phase=PHASE_FINAL,
                segment_coverage=sess.segment_coverage(),
                reading_coverage=sess.reading_coverage(),
                missing_segment_ids=sess.missing_segment_ids(),
                missing_segment_seqs=missing,
                verdict=verdict,
                replace_threshold=active.replace_pack_dp_z,
                partial_settlement=partial,
            )

            settlement = SegmentSettlement(
                session_id=sess.session_id,
                box_batch_id=sess.box_batch_id,
                report=report,
                publication=decision,
                received_segment_count=len(sess.segments),
                expected_segment_count=sess.expected_segment_count,
                retransmitted_segment_count=sess.retransmitted_segment_count,
                empty_segment_count=sess.empty_segment_count,
                unique_reading_count=len(sess.readings),
                duplicate_reading_count=sess.duplicate_reading_count,
                missing_segment_seqs=missing,
                settled_at_iso=_utc_now(),
            )
            sess.settlement = settlement
            sess.status = SESSION_SETTLED

            # Record the authoritative final alert (if any actionable verdict).
            dedup_key = (
                f"{sess.session_id}:{decision.action}:"
                f"{','.join(decision.replace_pack_slots)}"
            )
            if not any(a.dedup_key == dedup_key for a in sess.alert_records):
                record = AlertRecord(
                    alert_id=f"ALERT-{self._next_alert_seq():05d}",
                    session_id=sess.session_id,
                    phase=PHASE_FINAL,
                    action=decision.action,
                    status=report.overall_status,
                    slots=tuple(report.replace_pack_slots),
                    coverage=decision.coverage,
                    reason=decision.reason,
                    dedup_key=dedup_key,
                    emitted_at_iso=_utc_now(),
                )
                sess.alert_records.append(record)
                self._alerts.append(record)
                self._store.append_audit_event(
                    "ALERT_PUBLISHED",
                    sess.rule_version,
                    sess.box_batch_id,
                    {
                        "alert_id": record.alert_id,
                        "action": record.action,
                        "status": record.status,
                        "slots": list(record.slots),
                        "coverage": str(record.coverage),
                        "reason": record.reason,
                    },
                )

            self._store.append_audit_event(
                "SEGMENT_SESSION_COMPLETED",
                sess.rule_version,
                sess.box_batch_id,
                {
                    "session_id": sess.session_id,
                    "unique_reading_count": len(sess.readings),
                    "received_segment_count": len(sess.segments),
                    "missing_segment_seqs": list(missing),
                    "publication_action": decision.action,
                    "overall_status": report.overall_status,
                    "replayed": report.replayed,
                },
            )
            return settlement

    # -- rollback invalidation ---------------------------------------------

    def handle_rollback(self, receipt: RollbackReceipt) -> tuple[str, ...]:
        """Void every open session pinned to a rule version retracted by rollback."""
        voided: list[str] = []
        with self._lock:
            for sess in self._sessions.values():
                if sess.status != SESSION_OPEN:
                    continue
                if sess.rule_version > receipt.to_version:
                    self._void_session(
                        sess,
                        f"rollback v{receipt.from_version}->v{receipt.to_version}: "
                        f"old in-flight segments on v{sess.rule_version} voided ({receipt.reason})",
                    )
                    voided.append(sess.session_id)
            if voided:
                self._store.append_audit_event(
                    "SEGMENT_SESSIONS_VOIDED",
                    receipt.to_version,
                    "",
                    {"session_ids": voided, "rollback": receipt.to_dict()},
                )
        return tuple(voided)

    # -- internals ----------------------------------------------------------

    def _resolve_policy(
        self, policy: PublicationPolicy | dict[str, Any] | None
    ) -> PublicationPolicy:
        if policy is None:
            return self._policy
        if isinstance(policy, PublicationPolicy):
            return policy
        return PublicationPolicy.from_mapping(policy)

    def _next_alert_seq(self) -> int:
        self._alert_seq += 1
        return self._alert_seq

    def _void_session(self, sess: BoxSegmentSession, reason: str) -> None:
        sess.status = SESSION_VOIDED
        sess.void_reason = reason
        self._store.append_audit_event(
            "SEGMENT_SESSION_VOIDED",
            sess.rule_version,
            sess.box_batch_id,
            {"session_id": sess.session_id, "reason": reason},
        )

    def _build_ack(
        self,
        sess: BoxSegmentSession,
        segment: SegmentDelivery,
        *,
        duplicate: bool,
        new_readings: int = 0,
        duplicate_readings: int = 0,
    ) -> SegmentAck:
        return SegmentAck(
            session_id=sess.session_id,
            segment_id=segment.segment_id,
            segment_seq=segment.segment_seq,
            accepted=True,
            duplicate_segment=duplicate,
            new_reading_count=new_readings,
            duplicate_reading_count=duplicate_readings,
            segment_reading_count=len(segment.readings),
            unique_reading_count=len(sess.readings),
            received_segment_count=len(sess.segments),
            expected_segment_count=sess.expected_segment_count,
            segment_coverage=sess.segment_coverage(),
            missing_segment_seqs=sess.missing_segment_seqs(),
            future_held_count=sess.future_held_count(),
            session_status=sess.status,
        )
