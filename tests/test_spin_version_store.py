"""Unit tests for spin_version_store SQLite WAL versioning, idempotency, and rollbacks."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from spin_pump_reduce.spin_version_store import (
    IdempotencyConflictError,
    OptimisticLockError,
    SpinVersionStore,
    StaleBatchFrozenError,
    VersionNotFoundError,
)


class TestSpinVersionStore(unittest.TestCase):
    def test_seed_rule_and_publish_with_optimistic_lock(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            v1 = store.get_active_rule()
            self.assertEqual(v1.version, 1)
            v2 = store.publish_rule_version(1, {"dp_scale_mpa": "3.125"}, notes="adjust scale")
            self.assertEqual(v2.version, 2)
            self.assertEqual(v2.dp_scale_mpa, Decimal("3.125"))
            with self.assertRaises(OptimisticLockError):
                store.publish_rule_version(1, {"dp_scale_mpa": "4.0"}, notes="stale")
        finally:
            store.close()

    def test_idempotent_checkpoint_replay_and_conflict(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            ckpt = store.record_batch_checkpoint(
                batch_id="b-101",
                rule_version=1,
                step_index=1,
                payload_digest="digest-aaa",
                idempotency_key="idem-101",
                weights_json='{"base_dp_bias":"0.1"}',
                verdict_summary_json='{"overall_status":"NOMINAL"}',
            )
            self.assertFalse(ckpt.replayed)
            replay = store.record_batch_checkpoint(
                batch_id="b-101",
                rule_version=1,
                step_index=1,
                payload_digest="digest-aaa",
                idempotency_key="idem-101",
                weights_json='{"base_dp_bias":"0.1"}',
                verdict_summary_json='{"overall_status":"NOMINAL"}',
            )
            self.assertTrue(replay.replayed)
            with self.assertRaises(IdempotencyConflictError):
                store.record_batch_checkpoint(
                    batch_id="b-101",
                    rule_version=1,
                    step_index=2,
                    payload_digest="digest-bbb",
                    idempotency_key="idem-101",
                    weights_json="{}",
                    verdict_summary_json="{}",
                )
        finally:
            store.close()

    def test_rollback_retracts_and_freezes_stale_batches(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            store.record_batch_checkpoint("b-v1", 1, 1, "d1", "k1", '{"step":1}', "{}")
            v2 = store.publish_rule_version(1, {"base_lr": "0.05"}, "v2")
            store.record_batch_checkpoint("b-v2", v2.version, 2, "d2", "k2", '{"step":2}', "{}")

            receipt = store.rollback_to_version(1, v2.version, reason="drift spike")
            self.assertEqual(receipt.to_version, 1)
            self.assertEqual(receipt.frozen_batch_ids, ("b-v2",))
            self.assertTrue(store.is_batch_frozen("b-v2"))
            self.assertEqual(receipt.restored_weights_json, '{"step":1}')
            with self.assertRaises(StaleBatchFrozenError):
                store.assert_batch_allowed("b-v2", 1)
        finally:
            store.close()

    def test_wal_mode_enabled_on_disk_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "spin.db"
            store = SpinVersionStore(db_path)
            try:
                mode = store._conn.execute("PRAGMA journal_mode;").fetchone()[0]
                self.assertEqual(str(mode).lower(), "wal")
                snap = store.get_policy_snapshot()
                self.assertEqual(snap.active_rule.version, 1)
            finally:
                store.close()

    def test_rollback_missing_version_and_lock_mismatch(self) -> None:
        store = SpinVersionStore(":memory:")
        try:
            with self.assertRaises(VersionNotFoundError):
                store.rollback_to_version(99, 1, "missing")
            with self.assertRaises(OptimisticLockError):
                store.rollback_to_version(1, 2, "bad lock")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
