"""Unit tests for pump_reconcile_log end-to-end parity, idempotency, and rollback sync."""

from __future__ import annotations

import unittest

from spin_pump_reduce.pump_reconcile_log import PumpReconcileService
from spin_pump_reduce.spin_version_store import IdempotencyConflictError, SpinVersionStore, StaleBatchFrozenError
from spin_pump_reduce.spinneret_intake import PumpProbeReading


class TestPumpReconcileLog(unittest.TestCase):
    def _rows(self, count: int = 8) -> list[PumpProbeReading]:
        return [
            PumpProbeReading(
                sample_id=f"REC-{i}",
                beam_id="BEAM-A",
                pump_slot=f"P0{(i % 2) + 1}",
                window_epoch=600,
                ingest_seq=i,
                inlet_mpa=4.0,
                outlet_mpa=18.5 + i * 0.2,
                melt_temp_c=285.0,
                intrinsic_visc=0.64,
                is_padding=(i == count - 1),
            )
            for i in range(count)
        ]

    def test_end_to_end_batch_achieves_zero_parity_diff(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            report = svc.process_batch("rec-01", self._rows(), "key-rec-01", micro_batch_size=3)
            self.assertTrue(report.parity.parity_passed)
            self.assertEqual(str(report.parity.pre_post_scaled_diff), "0E-15")
            self.assertEqual(report.parity.padding_zeroed_count, 1)
            self.assertEqual(report.step_index, 1)
        finally:
            store.close()

    def test_idempotent_replay_does_not_double_step_weights(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            first = svc.process_batch("rec-02", self._rows(), "key-rec-02", micro_batch_size=2)
            second = svc.process_batch("rec-02", self._rows(), "key-rec-02", micro_batch_size=4)
            self.assertFalse(first.replayed)
            self.assertTrue(second.replayed)
            self.assertEqual(first.weights_json, second.weights_json)
            self.assertEqual(svc.scheduler.step_index, 1)
        finally:
            store.close()

    def test_conflicting_idempotency_key_raises_conflict(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            svc.process_batch("rec-03", self._rows(6), "key-shared")
            with self.assertRaises(IdempotencyConflictError):
                svc.process_batch("rec-04", self._rows(6), "key-shared")
        finally:
            store.close()

    def test_rollback_policy_restores_scheduler_and_freezes_retracted_batch(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            rep1 = svc.process_batch("b-v1", self._rows(6), "k-v1")
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "3.0"}, "v2")
            svc.process_batch("b-v2", self._rows(8), "k-v2", rule_version=v2.version)

            receipt = svc.rollback_policy(1, v2.version, reason="revert v2")
            self.assertEqual(receipt.frozen_batch_ids, ("b-v2",))
            self.assertEqual(svc.scheduler.weights.to_json(), rep1.weights_json)
            self.assertEqual(svc.scheduler.step_index, 1)
            with self.assertRaises(StaleBatchFrozenError):
                svc.process_batch("b-v2", self._rows(8), "k-v2-retry")
        finally:
            store.close()

    def test_state_summary_and_audit_events_are_recorded(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            svc = PumpReconcileService(store)
            svc.process_batch("b-sum", self._rows(5), "k-sum")
            summary = svc.get_state_summary()
            self.assertEqual(summary["committed_batch_count"], 1)
            self.assertEqual(summary["latest_checkpoint_batch_id"], "b-sum")
            events = store.list_audit_events(limit=10)
            self.assertTrue(any(e["event_type"] == "BATCH_RECONCILED" for e in events))
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
