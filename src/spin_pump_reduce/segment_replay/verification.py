"""End-to-end verification for segmented retransmission equivalence and timing policy.

This module turns the narrative acceptance criteria into executable checks:

* faulted segmented delivery (out-of-order / retransmit / empty segment / padding /
  ahead readings) settles to exactly the same booked weights and clog verdict as the
  whole-box direct report;
* the coverage-aware publication policy holds early, publishes early only when the
  critical slot evidence is complete, confirms the final verdict, and never emits a
  false replace alert when the critical segment is missing (deadline/partial path);
* rollback voids old-version in-flight sessions without booking anything;
* thousand-pump segmented continuation stays within 2x of direct whole-box cost in
  both elapsed time and tracemalloc peak memory.
"""

from __future__ import annotations

import random
import time
import tracemalloc
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Sequence

from spin_pump_reduce.segment_replay.contracts import (
    ACTION_HOLD,
    ACTION_PUBLISH_DEADLINE,
    ACTION_PUBLISH_EARLY,
    ACTION_PUBLISH_FINAL,
    ACTION_PUBLISH_PARTIAL,
    ContinuationPerf,
    PublicationPolicy,
    SegmentDelivery,
    SegmentReplayReport,
    SegmentScenarioCheck,
)
from spin_pump_reduce.segment_replay.service import SegmentReplayCoordinator
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading

_STRONG_SLOT = ("BEAM-A", "P04")
_NOMINAL_CHANNELS = (
    ("BEAM-A", "P01"),
    ("BEAM-A", "P02"),
    ("BEAM-A", "P03"),
    ("BEAM-B", "P01"),
    ("BEAM-B", "P02"),
    ("BEAM-B", "P03"),
    ("BEAM-B", "P04"),
)
_ALL_CHANNELS = _NOMINAL_CHANNELS + (_STRONG_SLOT,)


def build_pump_roster(pumps: int = 1000, seed: int = 101) -> list[PumpProbeReading]:
    """Build a thousand-level pump roster (10 beams x 100 slots by default)."""
    safe_pumps = max(1, int(pumps))
    beam_count = 10
    per_beam = max(1, safe_pumps // beam_count)
    rng = random.Random(seed)
    rows: list[PumpProbeReading] = []
    idx = 0
    for b in range(beam_count):
        beam = f"BEAM-{b:02d}"
        for s in range(per_beam):
            slot = f"P{s:03d}"
            inlet = 4.2 + rng.uniform(-0.2, 0.2)
            dp = 14.5 + rng.uniform(-1.0, 1.2)
            rows.append(
                PumpProbeReading(
                    sample_id=f"ROSTER-{idx:06d}",
                    beam_id=beam,
                    pump_slot=slot,
                    window_epoch=1200 + (idx % 3) * 60,
                    ingest_seq=idx,
                    inlet_mpa=round(inlet, 6),
                    outlet_mpa=round(inlet + dp, 6),
                    melt_temp_c=round(285.0 + rng.uniform(-2.0, 2.0), 3),
                    intrinsic_visc=round(0.64 + rng.uniform(-0.03, 0.03), 4),
                    shard_id=f"shard-{idx % 4}",
                )
            )
            idx += 1
    return rows


def build_clog_box(
    *,
    seed: int = 21,
    critical_dp: float = 23.6,
    include_padding: bool = False,
    include_future: bool = False,
) -> list[PumpProbeReading]:
    """Build an 8-channel x 3-window box with one strongly clogged critical pump."""
    rng = random.Random(seed)
    windows = (1200, 1260, 1320)
    rows: list[PumpProbeReading] = []
    idx = 0
    for beam, slot in _ALL_CHANNELS:
        critical = (beam, slot) == _STRONG_SLOT
        for window in windows:
            inlet = 4.2 + rng.uniform(-0.15, 0.15)
            dp = critical_dp + rng.uniform(-0.12, 0.12) if critical else 14.5 + rng.uniform(-0.7, 0.7)
            rows.append(
                PumpProbeReading(
                    sample_id=f"BOX-{beam}-{slot}-W{window}-{idx:03d}",
                    beam_id=beam,
                    pump_slot=slot,
                    window_epoch=window,
                    ingest_seq=idx,
                    inlet_mpa=round(inlet, 6),
                    outlet_mpa=round(inlet + dp, 6),
                    melt_temp_c=round(285.0 + rng.uniform(-2.0, 2.0), 3),
                    intrinsic_visc=round(0.64 + rng.uniform(-0.04, 0.04), 4),
                    shard_id=f"shard-{idx % 3}",
                )
            )
            idx += 1
    if include_padding:
        for pad_i in range(2):
            rows.append(
                PumpProbeReading(
                    sample_id=f"BOX-PAD-{pad_i}",
                    beam_id="BEAM-B",
                    pump_slot="P02",
                    window_epoch=1200 + pad_i * 60,
                    ingest_seq=idx,
                    inlet_mpa=1.0,
                    outlet_mpa=900.0,
                    melt_temp_c=285.0,
                    intrinsic_visc=0.64,
                    is_padding=True,
                )
            )
            idx += 1
    if include_future:
        inlet = 4.2
        rows.append(
            PumpProbeReading(
                sample_id="BOX-FUTURE-001",
                beam_id=_STRONG_SLOT[0],
                pump_slot=_STRONG_SLOT[1],
                window_epoch=1800,
                ingest_seq=idx,
                inlet_mpa=inlet,
                outlet_mpa=round(inlet + 23.0, 6),
                melt_temp_c=285.0,
                intrinsic_visc=0.64,
                shard_id="shard-0",
            )
        )
    return rows


def group_by_channel(
    readings: Sequence[PumpProbeReading],
    *,
    total_segments: int | None = None,
    id_prefix: str = "seg",
) -> list[SegmentDelivery]:
    """Group readings into one segment per canonical beam/slot channel."""
    groups: dict[tuple[str, str], list[PumpProbeReading]] = {}
    order: list[tuple[str, str]] = []
    for reading in readings:
        key = (reading.beam_id, reading.pump_slot)
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(reading)
    deliveries: list[SegmentDelivery] = []
    total = total_segments if total_segments is not None else len(order)
    for seq, key in enumerate(order):
        deliveries.append(
            SegmentDelivery(
                segment_id=f"{id_prefix}-{key[0]}-{key[1]}",
                segment_seq=seq,
                total_segments=total,
                readings=tuple(groups[key]),
            )
        )
    return deliveries


def shuffle_deliveries(
    deliveries: Sequence[SegmentDelivery], seed: int
) -> list[SegmentDelivery]:
    items = list(deliveries)
    random.Random(seed).shuffle(items)
    return items


@dataclass(frozen=True)
class SegmentParityComparison:
    equal: bool
    weights_equal: bool
    verdict_equal: bool
    digest_equal: bool
    step_equal: bool
    direct_status: str
    segmented_status: str
    direct_digest: str
    segmented_digest: str
    deferred_direct: int
    deferred_segmented: int
    unique_reading_count: int


def compare_segmented_vs_direct(
    readings: Sequence[PumpProbeReading],
    deliveries: Sequence[SegmentDelivery],
    *,
    watermark_epoch: int | None = None,
    micro_batch_size: int = 4,
    box_batch_id: str = "BOX-PARITY",
    idempotency_key: str = "box-parity-key",
) -> SegmentParityComparison:
    """Run the same box once direct and once via faulted segmented continuation."""
    direct_store = SpinVersionStore(":memory:")
    seg_store = SpinVersionStore(":memory:")
    try:
        direct_svc = PumpReconcileService(direct_store)
        direct_report = direct_svc.process_batch(
            box_batch_id,
            list(readings),
            f"{idempotency_key}-direct",
            micro_batch_size=micro_batch_size,
            current_watermark_epoch=watermark_epoch,
            rule_version=1,
        )

        seg_svc = PumpReconcileService(seg_store)
        coord = SegmentReplayCoordinator(seg_svc)
        session = coord.open_session(
            box_batch_id=box_batch_id,
            idempotency_key=idempotency_key,
            expected_segment_count=len(deliveries) and max(d.total_segments or len(deliveries) for d in deliveries),
            micro_batch_size=micro_batch_size,
            watermark_epoch=watermark_epoch,
            rule_version=1,
        )
        for delivery in deliveries:
            coord.submit_segment(session.session_id, delivery)
        settlement = coord.complete_session(
            session.session_id, watermark_epoch=watermark_epoch
        )
        seg_report = settlement.report

        weights_equal = direct_report.weights_json == seg_report.weights_json
        verdict_equal = (
            direct_report.overall_status == seg_report.overall_status
            and direct_report.replace_pack_slots == seg_report.replace_pack_slots
            and direct_report.warn_slots == seg_report.warn_slots
            and direct_report.quarantined_slots == seg_report.quarantined_slots
        )
        digest_equal = direct_report.parity.canonical_digest == seg_report.parity.canonical_digest
        step_equal = direct_report.step_index == seg_report.step_index
        equal = weights_equal and verdict_equal and digest_equal and step_equal
        return SegmentParityComparison(
            equal=equal,
            weights_equal=weights_equal,
            verdict_equal=verdict_equal,
            digest_equal=digest_equal,
            step_equal=step_equal,
            direct_status=direct_report.overall_status,
            segmented_status=seg_report.overall_status,
            direct_digest=direct_report.parity.canonical_digest,
            segmented_digest=seg_report.parity.canonical_digest,
            deferred_direct=direct_report.parity.deferred_future_count,
            deferred_segmented=seg_report.parity.deferred_future_count,
            unique_reading_count=settlement.unique_reading_count,
        )
    finally:
        direct_store.close()
        seg_store.close()


def measure_continuation_perf(
    pumps: int = 1000, segment_count: int = 20, seed: int = 101
) -> ContinuationPerf:
    """Compare direct whole-box cost against shuffled/retransmitted continuation."""
    rows = build_pump_roster(pumps=pumps, seed=seed)
    seg_n = max(2, min(segment_count, len(rows)))
    partitions = [rows[i::seg_n] for i in range(seg_n)]
    deliveries = [
        SegmentDelivery(
            segment_id=f"perf-seg-{i:02d}",
            segment_seq=i,
            total_segments=seg_n,
            readings=tuple(partitions[i]),
        )
        for i in range(seg_n)
    ]
    arrival = shuffle_deliveries(deliveries, seed=seed + 11)
    duplicate = deliveries[0]

    def _run_direct() -> Any:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            return svc.process_batch(
                "perf-direct-box",
                rows,
                "perf-direct-key",
                micro_batch_size=50,
                current_watermark_epoch=2000,
            )
        finally:
            store.close()

    def _run_segmented() -> Any:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            coord = SegmentReplayCoordinator(svc)
            sess = coord.open_session(
                box_batch_id="perf-seg-box",
                idempotency_key="perf-seg-key",
                expected_segment_count=seg_n,
                micro_batch_size=50,
                watermark_epoch=2000,
            )
            for delivery in arrival:
                coord.submit_segment(sess.session_id, delivery)
            coord.submit_segment(sess.session_id, duplicate)  # retransmitted segment
            return coord.complete_session(sess.session_id)
        finally:
            store.close()

    tracemalloc.start()
    t0 = time.perf_counter()
    direct_report = _run_direct()
    direct_ms = (time.perf_counter() - t0) * 1000.0
    _, direct_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    tracemalloc.start()
    t0 = time.perf_counter()
    settlement = _run_segmented()
    seg_ms = (time.perf_counter() - t0) * 1000.0
    _, seg_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    direct_peak_kib = direct_peak / 1024.0
    seg_peak_kib = seg_peak / 1024.0
    time_ratio = seg_ms / max(direct_ms, 1e-6)
    memory_ratio = seg_peak / max(direct_peak, 1)
    scale_ok = (
        direct_report.weights_json == settlement.report.weights_json
        and direct_report.overall_status == settlement.report.overall_status
        and direct_report.parity.canonical_digest
        == settlement.report.parity.canonical_digest
    )
    return ContinuationPerf(
        pumps=len(rows),
        segment_count=seg_n,
        direct_elapsed_ms=direct_ms,
        direct_peak_kib=direct_peak_kib,
        segmented_elapsed_ms=seg_ms,
        segmented_peak_kib=seg_peak_kib,
        time_ratio=time_ratio,
        memory_ratio=memory_ratio,
        within_two_x=bool(time_ratio <= 2.0 and memory_ratio <= 2.0 and scale_ok),
    )


class SegmentReplayVerificationRunner:
    """Runs all narrative acceptance checks for segmented retransmission."""

    def run_segmented_parity(self) -> tuple[SegmentScenarioCheck, SegmentParityComparison]:
        readings = build_clog_box(seed=21, include_padding=True, include_future=True)
        channel_segments = group_by_channel(readings, total_segments=9, id_prefix="fault")
        # The future reading rides inside the critical channel group; add one explicit
        # empty segment (seq 8) so the plan totals 9.
        empty_segment = SegmentDelivery(
            segment_id="fault-empty-slot",
            segment_seq=8,
            total_segments=9,
            readings=(),
        )
        plan = channel_segments + [empty_segment]
        arrival = shuffle_deliveries(plan, seed=99)
        # Retransmit one already-delivered segment exactly.
        retransmit = next(d for d in plan if d.segment_seq == 2)

        deliveries = list(arrival) + [retransmit]
        comparison = compare_segmented_vs_direct(
            readings,
            deliveries,
            watermark_epoch=1320,
            micro_batch_size=4,
            box_batch_id="SEG-PARITY-FAULTS",
            idempotency_key="seg-parity-faults",
        )
        detail = (
            f"weights={comparison.weights_equal} verdict={comparison.verdict_equal} "
            f"digest={comparison.digest_equal} deferred={comparison.deferred_segmented} "
            f"unique={comparison.unique_reading_count} status={comparison.segmented_status}"
        )
        check = SegmentScenarioCheck(
            name="segmented_faults_match_whole_direct",
            passed=comparison.equal
            and comparison.deferred_direct == comparison.deferred_segmented == 1,
            detail=detail,
        )
        return check, comparison

    def run_watermark_catchup_parity(self) -> SegmentScenarioCheck:
        readings = build_clog_box(seed=23, include_future=True)
        segments = group_by_channel(readings, id_prefix="wm")
        comparison = compare_segmented_vs_direct(
            readings,
            shuffle_deliveries(segments, seed=5),
            watermark_epoch=1800,
            micro_batch_size=4,
            box_batch_id="SEG-WM-CATCHUP",
            idempotency_key="seg-wm-catchup",
        )
        return SegmentScenarioCheck(
            name="ahead_readings_admitted_after_watermark_catchup",
            passed=comparison.equal and comparison.deferred_segmented == 0,
            detail=(
                f"equal={comparison.equal} deferred={comparison.deferred_segmented} "
                f"digest={comparison.direct_digest[:12]}"
            ),
        )

    def run_publication_timeline(self) -> tuple[SegmentScenarioCheck, tuple[Any, ...], dict[str, Any]]:
        readings = build_clog_box(seed=21, include_padding=False)
        segments = {d.segment_id: d for d in group_by_channel(readings, id_prefix="tl")}
        critical_id = f"tl-{_STRONG_SLOT[0]}-{_STRONG_SLOT[1]}"
        nominal_ids = [
            f"tl-{beam}-{slot}" for beam, slot in _NOMINAL_CHANNELS
        ]

        store = SpinVersionStore(":memory:")
        timeline: list[Any] = []
        detail_state: dict[str, Any] = {}
        try:
            svc = PumpReconcileService(store)
            coord = SegmentReplayCoordinator(svc)
            policy = PublicationPolicy(
                early_coverage=Decimal("0.50"),
                early_score_margin_ratio=Decimal("1.02"),
                early_min_valid_samples=1,
            )
            sess = coord.open_session(
                box_batch_id="POLICY-TIMELINE",
                idempotency_key="policy-timeline-key",
                expected_segment_count=8,
                policy=policy,
                micro_batch_size=4,
                rule_version=1,
            )

            # Three nominal segments arrive first (out of the canonical order).
            for sid in nominal_ids[:3]:
                coord.submit_segment(sess.session_id, segments[sid])
                dispatch = coord.evaluate_alert(sess.session_id)
                timeline.append(dispatch.decision)

            # Critical pump segment arrives: half the box covered, strong evidence.
            coord.submit_segment(sess.session_id, segments[critical_id])
            critical_dispatch = coord.evaluate_alert(sess.session_id)
            timeline.append(critical_dispatch.decision)
            early_action = critical_dispatch.decision.action
            early_alert = critical_dispatch.alert

            # Remaining nominal segments arrive; the early alert must stay stable.
            duplicate_alert_seen = False
            for sid in nominal_ids[3:]:
                coord.submit_segment(sess.session_id, segments[sid])
                dispatch = coord.evaluate_alert(sess.session_id)
                timeline.append(dispatch.decision)
                if dispatch.duplicate_alert:
                    duplicate_alert_seen = True

            settlement = coord.complete_session(sess.session_id)
            timeline.append(settlement.publication)

            direct_store = SpinVersionStore(":memory:")
            try:
                direct_svc = PumpReconcileService(direct_store)
                direct_report = direct_svc.process_batch(
                    "POLICY-TIMELINE-DIRECT",
                    readings,
                    "policy-timeline-direct-key",
                    micro_batch_size=4,
                    rule_version=1,
                )
            finally:
                direct_store.close()

            final_matches_direct = (
                settlement.report.weights_json == direct_report.weights_json
                and settlement.report.overall_status == direct_report.overall_status
                and settlement.report.replace_pack_slots == direct_report.replace_pack_slots
                and settlement.publication.action == ACTION_PUBLISH_FINAL
                and _STRONG_SLOT[0] + ":" + _STRONG_SLOT[1]
                in settlement.report.replace_pack_slots
            )
            actions = [d.action for d in timeline]
            passed = (
                actions[:3] == [ACTION_HOLD, ACTION_HOLD, ACTION_HOLD]
                and early_action == ACTION_PUBLISH_EARLY
                and early_alert is not None
                and duplicate_alert_seen
                and actions[-1] == ACTION_PUBLISH_FINAL
                and final_matches_direct
            )
            detail_state = {
                "actions": actions,
                "early_slots": list(critical_dispatch.decision.replace_pack_slots),
                "final_status": settlement.report.overall_status,
                "final_replace": list(settlement.report.replace_pack_slots),
                "duplicate_alert_seen": duplicate_alert_seen,
                "final_matches_direct": final_matches_direct,
            }
            check = SegmentScenarioCheck(
                name="publication_timing_early_then_confirmed",
                passed=passed,
                detail=(
                    f"actions={actions} early_slots={detail_state['early_slots']} "
                    f"final={settlement.report.overall_status}/"
                    f"{list(settlement.report.replace_pack_slots)} match_direct={final_matches_direct}"
                ),
            )
            return check, tuple(timeline), detail_state
        finally:
            store.close()

    def run_missing_segment_policy(self) -> SegmentScenarioCheck:
        readings = build_clog_box(seed=27, include_padding=False)
        segments = {d.segment_id: d for d in group_by_channel(readings, id_prefix="gap")}
        nominal_ids = [f"gap-{beam}-{slot}" for beam, slot in _NOMINAL_CHANNELS]
        critical_id = f"gap-{_STRONG_SLOT[0]}-{_STRONG_SLOT[1]}"

        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            coord = SegmentReplayCoordinator(svc)

            # 1) Critical segment alone with low coverage: strong signal but HOLD.
            sess_low = coord.open_session(
                box_batch_id="GAP-LOW-COVERAGE",
                idempotency_key="gap-low-key",
                expected_segment_count=8,
                policy=PublicationPolicy(early_coverage=Decimal("0.60")),
                micro_batch_size=4,
            )
            coord.submit_segment(sess_low.session_id, segments[critical_id])
            low_decision = coord.preview_publication(sess_low.session_id)
            low_holds = (
                low_decision.action == ACTION_HOLD
                and "BEAM-A:P04" in low_decision.replace_pack_slots
            )

            # 2) Only nominal segments arrive and the deadline passes: publish a
            #    partial/deadline notice WITHOUT a false replace alert.
            sess_gap = coord.open_session(
                box_batch_id="GAP-DEADLINE",
                idempotency_key="gap-deadline-key",
                expected_segment_count=8,
                policy=PublicationPolicy(
                    early_coverage=Decimal("0.60"), deadline_epoch=1000
                ),
                micro_batch_size=4,
            )
            for sid in nominal_ids[:3]:
                coord.submit_segment(sess_gap.session_id, segments[sid])
            before_deadline = coord.evaluate_alert(sess_gap.session_id, now_epoch=999)
            at_deadline = coord.evaluate_alert(sess_gap.session_id, now_epoch=1000)
            deadline_safe = (
                before_deadline.decision.action == ACTION_HOLD
                and at_deadline.decision.action == ACTION_PUBLISH_DEADLINE
                and at_deadline.decision.replace_pack_slots == ()
                and at_deadline.alert is not None
                and at_deadline.alert.slots == ()
            )

            # 3) Explicit completion without force must refuse while segments missing.
            incomplete_blocked = False
            try:
                coord.complete_session(sess_gap.session_id)
            except Exception as exc:  # SegmentIncompleteError expected
                incomplete_blocked = type(exc).__name__ == "SegmentIncompleteError"

            partial = coord.complete_session(sess_gap.session_id, force=True)
            partial_ok = (
                partial.publication.action == ACTION_PUBLISH_PARTIAL
                and partial.report.overall_status == "NOMINAL"
                and partial.report.replace_pack_slots == ()
                and len(partial.missing_segment_seqs) == 5
            )

            passed = low_holds and deadline_safe and incomplete_blocked and partial_ok
            detail = (
                f"low_hold={low_holds}({low_decision.reason}) deadline_safe={deadline_safe} "
                f"incomplete_blocked={incomplete_blocked} partial_ok={partial_ok} "
                f"partial_status={partial.report.overall_status}"
            )
            return SegmentScenarioCheck(name="missing_segment_publication_guard", passed=passed, detail=detail)
        finally:
            store.close()

    def run_rollback_inflight_void(self) -> tuple[SegmentScenarioCheck, tuple[str, ...]]:
        readings = build_clog_box(seed=31, include_padding=False)
        first_segments = group_by_channel(readings[:12], id_prefix="rb-a")
        second_segments = group_by_channel(readings[12:], id_prefix="rb-b")

        store = SpinVersionStore(":memory:")
        voided_ids: tuple[str, ...] = ()
        try:
            svc = PumpReconcileService(store)
            coord = SegmentReplayCoordinator(svc)

            rep_v1 = svc.process_batch("rb-base-v1", readings[:8], "rb-base-v1-key")
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "3.000"}, "segment rule v2")
            svc.process_batch("rb-committed-v2", readings, "rb-committed-v2-key", rule_version=v2.version)

            sess = coord.open_session(
                box_batch_id="inflight-v2-box",
                idempotency_key="inflight-v2-key",
                expected_segment_count=2,
                rule_version=v2.version,
                micro_batch_size=4,
            )
            # Two in-flight segments bound to the v2 line.
            coord.submit_segment(
                sess.session_id,
                SegmentDelivery("inflight-seg-0", 0, tuple(r for d in first_segments for r in d.readings), 2),
            )
            coord.submit_segment(
                sess.session_id,
                SegmentDelivery("inflight-seg-1", 1, tuple(r for d in second_segments for r in d.readings), 2),
            )

            receipt = svc.rollback_policy(1, v2.version, reason="rollback voids in-flight v2 segments")
            voided_ids = coord.handle_rollback(receipt)

            submit_blocked = False
            complete_blocked = False
            try:
                coord.submit_segment(
                    sess.session_id,
                    SegmentDelivery("inflight-seg-2", 2, (), 3),
                )
            except Exception as exc:
                submit_blocked = type(exc).__name__ == "SegmentVersionVoidedError"
            try:
                coord.complete_session(sess.session_id)
            except Exception as exc:
                complete_blocked = type(exc).__name__ == "SegmentVersionVoidedError"

            checkpoint = store.get_checkpoint_by_key("inflight-v2-key")
            scheduler_restored = svc.scheduler.weights.to_json() == rep_v1.weights_json
            receipt_freezes = "rb-committed-v2" in receipt.frozen_batch_ids
            session_voided = coord.get_session(sess.session_id).status == "VOIDED"
            passed = (
                voided_ids == (sess.session_id,)
                and session_voided
                and submit_blocked
                and complete_blocked
                and checkpoint is None
                and scheduler_restored
                and receipt_freezes
            )
            detail = (
                f"voided={list(voided_ids)} session_status={coord.get_session(sess.session_id).status} "
                f"submit_blocked={submit_blocked} complete_blocked={complete_blocked} "
                f"booking_exists={checkpoint is not None} scheduler_restored={scheduler_restored} "
                f"frozen={list(receipt.frozen_batch_ids)}"
            )
            return SegmentScenarioCheck(
                name="rollback_voids_old_inflight_segments", passed=passed, detail=detail
            ), voided_ids
        finally:
            store.close()

    def run_all(
        self, *, seed: int = 42, pumps: int = 1000, segment_count: int = 20
    ) -> SegmentReplayReport:
        parity_check, _comparison = self.run_segmented_parity()
        wm_check = self.run_watermark_catchup_parity()
        timeline_check, timeline, _state = self.run_publication_timeline()
        gap_check = self.run_missing_segment_policy()
        rollback_check, voided_ids = self.run_rollback_inflight_void()
        perf = measure_continuation_perf(pumps=pumps, segment_count=segment_count, seed=seed)
        perf_check = SegmentScenarioCheck(
            name="thousand_pump_continuation_within_2x",
            passed=perf.within_two_x,
            detail=(
                f"pumps={perf.pumps} time_ratio={perf.time_ratio:.3f} "
                f"memory_ratio={perf.memory_ratio:.3f} "
                f"direct={perf.direct_elapsed_ms:.1f}ms/{perf.direct_peak_kib:.0f}KiB "
                f"segmented={perf.segmented_elapsed_ms:.1f}ms/{perf.segmented_peak_kib:.0f}KiB"
            ),
        )
        scenarios = (parity_check, wm_check, timeline_check, gap_check, rollback_check, perf_check)
        parity_equal = _comparison.equal
        all_passed = all(s.passed for s in scenarios)
        return SegmentReplayReport(
            all_passed=all_passed,
            parity_equal=parity_equal,
            weights_equal=_comparison.weights_equal,
            verdict_equal=_comparison.verdict_equal,
            digest_equal=_comparison.digest_equal,
            scenarios=scenarios,
            policy_timeline=timeline,
            perf=perf,
            rollback_voided_session_ids=voided_ids,
        )


def run_segment_replay_verification(
    *, seed: int = 42, pumps: int = 1000, segment_count: int = 20
) -> SegmentReplayReport:
    """Module-level convenience entry point used by the CLI and tests."""
    return SegmentReplayVerificationRunner().run_all(
        seed=seed, pumps=pumps, segment_count=segment_count
    )
