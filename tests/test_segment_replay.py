"""Acceptance tests for segmented retransmission continuation and alert timing.

These tests mirror the problem statement: fault-prone segmented delivery
(out-of-order, retransmit, empty slots, ahead readings) must book exactly the same
melt attenuation parameters and screen-change conclusion as a whole-box direct
report; thousand-pump continuation stays within 2x cost; rollback voids in-flight
old-version segments; and the system decides when to publish the filter-change alert
while segments are missing.
"""

from __future__ import annotations

import contextlib
import io
import json
import unittest
from decimal import Decimal

from spin_pump_reduce.cli import main as cli_main
from spin_pump_reduce.http_api import SpinHttpApp
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.segment_replay.contracts import (
    ACTION_HOLD,
    ACTION_PUBLISH_DEADLINE,
    ACTION_PUBLISH_EARLY,
    ACTION_PUBLISH_FINAL,
    ACTION_PUBLISH_PARTIAL,
    PublicationPolicy,
    SegmentDelivery,
    SegmentIncompleteError,
    SegmentVersionVoidedError,
)
from spin_pump_reduce.segment_replay.service import SegmentReplayCoordinator
from spin_pump_reduce.segment_replay.verification import (
    build_clog_box,
    build_pump_roster,
    group_by_channel,
    measure_continuation_perf,
    run_segment_replay_verification,
    shuffle_deliveries,
)
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading


def _simple_box() -> list[PumpProbeReading]:
    return [
        PumpProbeReading(f"S{i}", "BEAM-A", f"P0{(i % 3) + 1}", 1200 + (i % 2) * 60, i,
                         4.0, 18.0 + i * 0.25, 285.0, 0.64)
        for i in range(9)
    ]


class TestSegmentedParity(unittest.TestCase):
    def test_faulted_segments_via_service_match_direct_whole_box(self) -> None:
        readings = build_clog_box(seed=21, include_padding=True, include_future=True)
        channels = group_by_channel(readings, total_segments=9, id_prefix="t")
        empty = SegmentDelivery("t-empty", 8, (), total_segments=9)
        plan = channels + [empty]
        arrival = shuffle_deliveries(plan, seed=123)
        retransmit = next(d for d in plan if d.segment_seq == 3)

        direct_store = SpinVersionStore(":memory:")
        seg_store = SpinVersionStore(":memory:")
        try:
            direct = PumpReconcileService(direct_store).process_batch(
                "BOX-EQ", readings, "box-eq-direct-key",
                micro_batch_size=4, current_watermark_epoch=1320,
            )

            svc = PumpReconcileService(seg_store)
            coord = svc.segment_coordinator()
            session = coord.open_session(
                box_batch_id="BOX-EQ",
                idempotency_key="box-eq-seg-key",
                expected_segment_count=9,
                micro_batch_size=4,
                watermark_epoch=1320,
            )
            acks = []
            for delivery in arrival:
                acks.append(coord.submit_segment(session.session_id, delivery))
            # Exact retransmission of an already accepted segment.
            re_ack = coord.submit_segment(session.session_id, retransmit)
            settlement = coord.complete_session(
                session.session_id, watermark_epoch=1320
            )
            segmented = settlement.report

            self.assertTrue(all(a.accepted for a in acks))
            self.assertTrue(re_ack.duplicate_segment)
            self.assertEqual(re_ack.new_reading_count, 0)
            # 27 unique samples (24 physical + 2 padding + 1 ahead); retransmit adds none.
            self.assertEqual(settlement.unique_reading_count, len(readings))
            self.assertEqual(settlement.duplicate_reading_count, 0)
            self.assertEqual(settlement.empty_segment_count, 1)
            self.assertEqual(settlement.received_segment_count, 9)

            # Booked melt attenuation parameters are byte-identical JSON.
            self.assertEqual(segmented.weights_json, direct.weights_json)
            self.assertEqual(segmented.step_index, direct.step_index)
            # Screen-change conclusion (status + slot lists + canonical digest) identical.
            self.assertEqual(segmented.overall_status, direct.overall_status)
            self.assertEqual(segmented.replace_pack_slots, direct.replace_pack_slots)
            self.assertEqual(segmented.warn_slots, direct.warn_slots)
            self.assertEqual(segmented.quarantined_slots, direct.quarantined_slots)
            self.assertEqual(
                segmented.parity.canonical_digest, direct.parity.canonical_digest
            )
            self.assertEqual(
                segmented.parity.deferred_future_count,
                direct.parity.deferred_future_count,
                1,
            )
            self.assertEqual(settlement.publication.action, ACTION_PUBLISH_FINAL)
        finally:
            direct_store.close()
            seg_store.close()

    def test_duplicate_sample_ids_across_segments_are_collapsed(self) -> None:
        rows = _simple_box()
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            coord = SegmentReplayCoordinator(svc)
            sess = coord.open_session(
                box_batch_id="DUP-BOX", idempotency_key="dup-key",
                expected_segment_count=2, micro_batch_size=4,
            )
            coord.submit_segment(
                sess.session_id,
                SegmentDelivery("seg-0", 0, tuple(rows[:5]), total_segments=2),
            )
            # Overlapping segment re-sends two samples that already arrived.
            overlap = rows[3:7]
            ack = coord.submit_segment(
                sess.session_id,
                SegmentDelivery("seg-1", 1, tuple(overlap), total_segments=2),
            )
            self.assertEqual(ack.duplicate_reading_count, 2)
            self.assertEqual(ack.new_reading_count, 2)
            self.assertEqual(ack.unique_reading_count, 7)
            settlement = coord.complete_session(sess.session_id)
            self.assertEqual(settlement.unique_reading_count, 7)

            direct = PumpReconcileService(SpinVersionStore(":memory:")).process_batch(
                "DUP-BOX-DIRECT", rows[:7], "dup-direct-key", micro_batch_size=4
            )
            self.assertEqual(settlement.report.weights_json, direct.weights_json)
            self.assertEqual(
                settlement.report.parity.canonical_digest, direct.parity.canonical_digest
            )
        finally:
            store.close()

    def test_empty_segment_and_unknown_total_complete_cleanly(self) -> None:
        rows = _simple_box()
        store = SpinVersionStore(":memory:")
        try:
            coord = SegmentReplayCoordinator(PumpReconcileService(store))
            sess = coord.open_session(
                box_batch_id="EMPTY-BOX", idempotency_key="empty-key", micro_batch_size=4
            )
            ack_empty = coord.submit_segment(
                sess.session_id, SegmentDelivery("empty", 0, ())
            )
            self.assertEqual(ack_empty.segment_reading_count, 0)
            self.assertEqual(ack_empty.received_segment_count, 1)
            ack_rows = coord.submit_segment(
                sess.session_id,
                SegmentDelivery("rows", 1, tuple(rows)),
            )
            self.assertEqual(ack_rows.unique_reading_count, len(rows))
            settlement = coord.complete_session(sess.session_id)
            self.assertEqual(settlement.empty_segment_count, 1)
            self.assertTrue(settlement.report.parity.parity_passed)
        finally:
            store.close()

    def test_ahead_reading_then_watermark_catchup_matches_direct(self) -> None:
        rows = [
            PumpProbeReading("A1", "BEAM-A", "P01", 1200, 0, 4.0, 18.0, 285.0, 0.64),
            PumpProbeReading("A2", "BEAM-A", "P01", 1800, 1, 4.0, 20.0, 285.0, 0.64),
        ]
        store = SpinVersionStore(":memory:")
        try:
            coord = SegmentReplayCoordinator(PumpReconcileService(store))
            sess = coord.open_session(
                box_batch_id="AHEAD-BOX", idempotency_key="ahead-key",
                expected_segment_count=1, watermark_epoch=1260,
            )
            ack = coord.submit_segment(
                sess.session_id, SegmentDelivery("s0", 0, tuple(rows), total_segments=1)
            )
            self.assertEqual(ack.future_held_count, 1)
            held = coord.advance_watermark(sess.session_id, 1800)
            self.assertEqual(held, 0)
            settlement = coord.complete_session(sess.session_id, watermark_epoch=1800)
            self.assertEqual(settlement.report.parity.deferred_future_count, 0)

            direct_store = SpinVersionStore(":memory:")
            try:
                direct = PumpReconcileService(direct_store).process_batch(
                    "AHEAD-BOX", rows, "ahead-direct-key",
                    current_watermark_epoch=1800,
                )
                self.assertEqual(settlement.report.weights_json, direct.weights_json)
                self.assertEqual(
                    settlement.report.parity.canonical_digest,
                    direct.parity.canonical_digest,
                )
            finally:
                direct_store.close()
        finally:
            store.close()


class TestPublicationTiming(unittest.TestCase):
    def _timeline_world(self):
        readings = build_clog_box(seed=21)
        segments = {d.segment_id: d for d in group_by_channel(readings, id_prefix="ut")}
        return readings, segments

    def test_hold_early_publish_then_final_confirms_without_reversal(self) -> None:
        readings, segments = self._timeline_world()
        nominal_ids = [
            f"ut-{beam}-{slot}"
            for beam, slot in (
                ("BEAM-A", "P01"), ("BEAM-A", "P02"), ("BEAM-A", "P03"),
                ("BEAM-B", "P01"), ("BEAM-B", "P02"), ("BEAM-B", "P03"), ("BEAM-B", "P04"),
            )
        ]
        critical_id = "ut-BEAM-A-P04"
        store = SpinVersionStore(":memory:")
        try:
            coord = SegmentReplayCoordinator(PumpReconcileService(store))
            sess = coord.open_session(
                box_batch_id="UT-TIMELINE", idempotency_key="ut-timeline-key",
                expected_segment_count=8,
                policy=PublicationPolicy(
                    early_coverage=Decimal("0.50"),
                    early_score_margin_ratio=Decimal("1.02"),
                ),
            )
            decisions = []
            for sid in nominal_ids[:3]:
                coord.submit_segment(sess.session_id, segments[sid])
                decisions.append(coord.evaluate_alert(sess.session_id).decision.action)
            self.assertEqual(decisions, [ACTION_HOLD, ACTION_HOLD, ACTION_HOLD])

            coord.submit_segment(sess.session_id, segments[critical_id])
            early = coord.evaluate_alert(sess.session_id)
            self.assertEqual(early.decision.action, ACTION_PUBLISH_EARLY)
            self.assertIn("BEAM-A:P04", early.decision.replace_pack_slots)
            self.assertIsNotNone(early.alert)

            # Remaining segments arrive: same conclusion, alert deduplicated.
            duplicate_seen = False
            for sid in nominal_ids[3:]:
                coord.submit_segment(sess.session_id, segments[sid])
                dispatch = coord.evaluate_alert(sess.session_id)
                duplicate_seen = duplicate_seen or dispatch.duplicate_alert
                self.assertEqual(dispatch.decision.action, ACTION_PUBLISH_EARLY)
            self.assertTrue(duplicate_seen)

            settlement = coord.complete_session(sess.session_id)
            self.assertEqual(settlement.publication.action, ACTION_PUBLISH_FINAL)
            self.assertEqual(settlement.report.overall_status, "REPLACE_REQUIRED")
            self.assertIn("BEAM-A:P04", settlement.report.replace_pack_slots)

            direct_store = SpinVersionStore(":memory:")
            try:
                direct = PumpReconcileService(direct_store).process_batch(
                    "UT-TIMELINE-DIRECT", readings, "ut-timeline-direct-key"
                )
                self.assertEqual(settlement.report.weights_json, direct.weights_json)
                self.assertEqual(
                    settlement.report.replace_pack_slots, direct.replace_pack_slots
                )
            finally:
                direct_store.close()
        finally:
            store.close()

    def test_low_coverage_holds_even_with_strong_replace_signal(self) -> None:
        _readings, segments = self._timeline_world()
        store = SpinVersionStore(":memory:")
        try:
            coord = SegmentReplayCoordinator(PumpReconcileService(store))
            sess = coord.open_session(
                box_batch_id="UT-LOW", idempotency_key="ut-low-key",
                expected_segment_count=8,
                policy=PublicationPolicy(early_coverage=Decimal("0.60")),
            )
            coord.submit_segment(sess.session_id, segments["ut-BEAM-A-P04"])
            decision = coord.preview_publication(sess.session_id)
            self.assertEqual(decision.action, ACTION_HOLD)
            self.assertEqual(decision.reason, "coverage_below_early_floor")
            self.assertIn("BEAM-A:P04", decision.replace_pack_slots)
        finally:
            store.close()

    def test_missing_critical_segment_deadline_and_partial_settle_no_false_replace(self) -> None:
        _readings, segments = self._timeline_world()
        nominal_ids = [
            f"ut-{beam}-{slot}"
            for beam, slot in (
                ("BEAM-A", "P01"), ("BEAM-A", "P02"), ("BEAM-A", "P03"),
            )
        ]
        store = SpinVersionStore(":memory:")
        try:
            coord = SegmentReplayCoordinator(PumpReconcileService(store))
            sess = coord.open_session(
                box_batch_id="UT-GAP", idempotency_key="ut-gap-key",
                expected_segment_count=8,
                policy=PublicationPolicy(deadline_epoch=1000),
            )
            for sid in nominal_ids:
                coord.submit_segment(sess.session_id, segments[sid])

            before = coord.evaluate_alert(sess.session_id, now_epoch=999)
            self.assertEqual(before.decision.action, ACTION_HOLD)
            deadline = coord.evaluate_alert(sess.session_id, now_epoch=1000)
            self.assertEqual(deadline.decision.action, ACTION_PUBLISH_DEADLINE)
            self.assertEqual(deadline.decision.replace_pack_slots, ())
            self.assertEqual(deadline.alert.slots, ())

            with self.assertRaises(SegmentIncompleteError) as ctx:
                coord.complete_session(sess.session_id)
            self.assertEqual(len(ctx.exception.missing_segment_seqs), 5)

            partial = coord.complete_session(sess.session_id, force=True)
            self.assertEqual(partial.publication.action, ACTION_PUBLISH_PARTIAL)
            self.assertEqual(partial.report.overall_status, "NOMINAL")
            self.assertEqual(partial.report.replace_pack_slots, ())
        finally:
            store.close()


class TestRollbackVoiding(unittest.TestCase):
    def test_rollback_through_service_voids_inflight_segments(self) -> None:
        readings = build_clog_box(seed=31)
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            baseline = svc.process_batch("rb-base", readings[:8], "rb-base-key")
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "3.000"}, "v2")
            svc.process_batch("rb-v2-committed", readings, "rb-v2-key", rule_version=v2.version)

            coord = svc.segment_coordinator()
            sess = coord.open_session(
                box_batch_id="rb-inflight", idempotency_key="rb-inflight-key",
                expected_segment_count=1, rule_version=v2.version,
            )
            coord.submit_segment(
                sess.session_id,
                SegmentDelivery("rb-seg-0", 0, tuple(readings), total_segments=1,
                                rule_version=v2.version),
            )

            receipt = svc.rollback_policy(1, v2.version, reason="unit rollback")
            self.assertIn("rb-v2-committed", receipt.frozen_batch_ids)
            self.assertEqual(coord.get_session(sess.session_id).status, "VOIDED")
            self.assertEqual(
                coord.get_session(sess.session_id).void_reason is not None, True
            )

            with self.assertRaises(SegmentVersionVoidedError):
                coord.submit_segment(
                    sess.session_id,
                    SegmentDelivery("rb-seg-1", 1, (), total_segments=2),
                )
            with self.assertRaises(SegmentVersionVoidedError):
                coord.complete_session(sess.session_id)

            # The voided session never booked a checkpoint or moved the scheduler.
            self.assertIsNone(store.get_checkpoint_by_key("rb-inflight-key"))
            self.assertEqual(svc.scheduler.weights.to_json(), baseline.weights_json)
            self.assertEqual(svc.scheduler.step_index, baseline.step_index)
        finally:
            store.close()

    def test_stale_version_segment_after_rollback_is_rejected_over_http_map(self) -> None:
        app = SpinHttpApp(":memory:")
        try:
            v2 = app.store.publish_rule_version(1, {"dp_scale_mpa": "3.0"}, "v2")
            body = json.dumps({
                "box_batch_id": "HTTP-RB", "idempotency_key": "http-rb-seg-key",
                "expected_segment_count": 1, "rule_version": v2.version,
            }).encode()
            code, opened = app.dispatch("POST", "/api/v1/spin/box-sessions", body)
            self.assertEqual(code, 201)
            sid = opened["session"]["session_id"]
            seg = json.dumps({
                "segment_id": "s0", "segment_seq": 0, "total_segments": 1,
                "rule_version": v2.version,
                "readings": [
                    {"sample_id": "R1", "beam_id": "B1", "pump_slot": "P01",
                     "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 19.0}
                ],
            }).encode()
            self.assertEqual(
                app.dispatch("POST", f"/api/v1/spin/box-sessions/{sid}/segments", seg)[0],
                200,
            )
            rb = json.dumps({"target_version": 1, "expected_current_version": v2.version}).encode()
            self.assertEqual(
                app.dispatch("POST", "/api/v1/spin/policies/rollback", rb)[0], 200
            )
            code, payload = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/complete", b"{}"
            )
            self.assertEqual(code, 409)
            self.assertEqual(payload["error"], "segment_conflict")
        finally:
            app.close()


class TestPerformanceAndRunner(unittest.TestCase):
    def test_thousand_pump_continuation_within_two_x_time_and_memory(self) -> None:
        roster = build_pump_roster(pumps=1000, seed=101)
        self.assertEqual(len(roster), 1000)
        perf = measure_continuation_perf(pumps=1000, segment_count=20, seed=42)
        self.assertEqual(perf.pumps, 1000)
        self.assertLessEqual(perf.time_ratio, 2.0)
        self.assertLessEqual(perf.memory_ratio, 2.0)
        self.assertTrue(perf.within_two_x)

    def test_full_verification_runner_all_checks_pass_at_reduced_scale(self) -> None:
        report = run_segment_replay_verification(seed=7, pumps=240, segment_count=8)
        self.assertTrue(report.all_passed)
        self.assertTrue(report.parity_equal and report.weights_equal)
        self.assertTrue(report.verdict_equal and report.digest_equal)
        self.assertEqual(len(report.scenarios), 6)
        self.assertTrue(all(s.passed for s in report.scenarios))
        self.assertIsNotNone(report.perf)
        self.assertTrue(report.perf.within_two_x)
        self.assertGreaterEqual(len(report.policy_timeline), 5)

    def test_cli_segment_replay_exits_zero(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            exit_code = cli_main(["segment-replay", "--pumps", "160", "--segments", "8"])
        self.assertEqual(exit_code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "segment-replay")
        self.assertTrue(payload["report"]["all_passed"])


class TestBoxSessionHttp(unittest.TestCase):
    def test_http_session_lifecycle_and_not_found(self) -> None:
        app = SpinHttpApp(":memory:")
        try:
            body = json.dumps({
                "box_batch_id": "HTTP-LIFE", "idempotency_key": "http-life-key",
                "expected_segment_count": 1,
                "policy": {"early_coverage": "0.5", "deadline_epoch": 5000},
            }).encode()
            code, opened = app.dispatch("POST", "/api/v1/spin/box-sessions", body)
            self.assertEqual(code, 201)
            sid = opened["session"]["session_id"]
            self.assertEqual(opened["policy"]["early_coverage"], "0.5")

            seg = json.dumps({
                "segment_id": "s0", "segment_seq": 0, "total_segments": 1,
                "readings": [
                    {"sample_id": "H1", "beam_id": "B1", "pump_slot": "P01",
                     "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 19.0},
                    {"sample_id": "H2", "beam_id": "B1", "pump_slot": "P02",
                     "window_epoch": 60, "inlet_mpa": 4.0, "outlet_mpa": 20.0},
                ],
            }).encode()
            code, ack_body = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/segments", seg
            )
            self.assertEqual(code, 200)
            self.assertEqual(ack_body["ack"]["received_segment_count"], 1)

            code, eval_body = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/evaluate-alert", b"{}"
            )
            self.assertEqual(code, 200)
            self.assertIn(eval_body["decision"]["action"], {
                ACTION_HOLD, ACTION_PUBLISH_EARLY, ACTION_PUBLISH_DEADLINE
            })

            code, done = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/complete", b"{}"
            )
            self.assertEqual(code, 201)
            self.assertEqual(done["publication"]["action"], ACTION_PUBLISH_FINAL)
            self.assertTrue(done["report"]["parity"]["parity_passed"])

            code, again = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/complete", b"{}"
            )
            self.assertEqual(code, 200)
            self.assertEqual(again["session_id"], sid)

            code, listing = app.dispatch("GET", "/api/v1/spin/box-sessions", b"")
            self.assertEqual(code, 200)
            self.assertTrue(any(s["session_id"] == sid for s in listing["sessions"]))

            code, missing = app.dispatch(
                "GET", "/api/v1/spin/box-sessions/does-not-exist", b""
            )
            self.assertEqual(code, 404)
            self.assertEqual(missing["error"], "session_not_found")

            # Malformed segment payload on a fresh session -> 400 validation error.
            bad_open = json.dumps({
                "box_batch_id": "HTTP-LIFE-BAD", "idempotency_key": "http-life-bad-key",
                "expected_segment_count": 1,
            }).encode()
            code, bad_opened = app.dispatch("POST", "/api/v1/spin/box-sessions", bad_open)
            self.assertEqual(code, 201)
            bad_sid = bad_opened["session"]["session_id"]
            bad_seg = json.dumps({"segment_id": "x", "segment_seq": 0,
                                  "readings": [{"sample_id": "", "beam_id": "B",
                                                "pump_slot": "P", "window_epoch": 1}]}).encode()
            code, bad = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{bad_sid}/segments", bad_seg
            )
            self.assertEqual(code, 400)
            self.assertEqual(bad["error"], "validation_error")

            # Submitting to a settled session is a conflict.
            code, settled = app.dispatch(
                "POST", f"/api/v1/spin/box-sessions/{sid}/segments", seg
            )
            self.assertEqual(code, 409)
            self.assertEqual(settled["error"], "segment_conflict")
        finally:
            app.close()


if __name__ == "__main__":
    unittest.main()
