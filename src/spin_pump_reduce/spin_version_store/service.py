"""SQLite WAL persistence for rule versions, idempotent checkpoints, and rollbacks."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from spin_pump_reduce.spin_version_store.contracts import (
    BatchCheckpoint,
    IdempotencyConflictError,
    OptimisticLockError,
    PolicySnapshot,
    RollbackReceipt,
    SpinRuleVersion,
    StaleBatchFrozenError,
    VersionNotFoundError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _default_rule() -> SpinRuleVersion:
    return SpinRuleVersion(
        version=1,
        ref_temp_c=Decimal("285.0"),
        ref_visc_dl_g=Decimal("0.640"),
        dp_baseline_mpa=Decimal("14.500"),
        dp_scale_mpa=Decimal("2.500"),
        min_scale_guard=Decimal("0.0001"),
        base_lr=Decimal("0.080"),
        l2_decay=Decimal("0.015"),
        clip_norm=Decimal("5.000"),
        warn_dp_z=Decimal("1.800"),
        replace_pack_dp_z=Decimal("3.200"),
        outlier_shard_ratio=Decimal("2.400"),
        notes="initial baseline polyester manifold profile",
        created_at_iso=_utc_now(),
    )


class SpinVersionStore:
    """Transactional SQLite WAL store coordinating policy versions and checkpoints."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._configure_pragmas()
        self._init_schema()
        self._ensure_seed_rule()

    def close(self) -> None:
        self._conn.close()

    def _configure_pragmas(self) -> None:
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")

    def _init_schema(self) -> None:
        self._conn.executescript(
            "CREATE TABLE IF NOT EXISTS rule_versions ("
            "version INTEGER PRIMARY KEY, ref_temp_c TEXT NOT NULL, ref_visc_dl_g TEXT NOT NULL, "
            "dp_baseline_mpa TEXT NOT NULL, dp_scale_mpa TEXT NOT NULL, min_scale_guard TEXT NOT NULL, "
            "base_lr TEXT NOT NULL, l2_decay TEXT NOT NULL, clip_norm TEXT NOT NULL, warn_dp_z TEXT NOT NULL, "
            "replace_pack_dp_z TEXT NOT NULL, outlier_shard_ratio TEXT NOT NULL, notes TEXT NOT NULL, "
            "created_at_iso TEXT NOT NULL);"
            "CREATE TABLE IF NOT EXISTS active_state ("
            "singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1), "
            "active_version INTEGER NOT NULL REFERENCES rule_versions(version), updated_at_iso TEXT NOT NULL);"
            "CREATE TABLE IF NOT EXISTS batch_checkpoints ("
            "batch_id TEXT PRIMARY KEY, rule_version INTEGER NOT NULL, step_index INTEGER NOT NULL, "
            "payload_digest TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE, weights_json TEXT NOT NULL, "
            "verdict_summary_json TEXT NOT NULL, status TEXT NOT NULL, created_at_iso TEXT NOT NULL);"
            "CREATE TABLE IF NOT EXISTS frozen_batches ("
            "batch_id TEXT PRIMARY KEY, rule_version INTEGER NOT NULL, reason TEXT NOT NULL, "
            "frozen_at_iso TEXT NOT NULL);"
            "CREATE TABLE IF NOT EXISTS audit_journal ("
            "entry_id INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL, "
            "rule_version INTEGER NOT NULL, batch_id TEXT NOT NULL, detail_json TEXT NOT NULL, "
            "created_at_iso TEXT NOT NULL);"
        )
        self._conn.commit()

    def _ensure_seed_rule(self) -> None:
        row = self._conn.execute("SELECT active_version FROM active_state WHERE singleton_id = 1").fetchone()
        if row is not None:
            return
        seed = _default_rule()
        with self._conn:
            self._insert_rule_row(seed)
            self._conn.execute(
                "INSERT INTO active_state (singleton_id, active_version, updated_at_iso) VALUES (1, ?, ?)",
                (seed.version, seed.created_at_iso),
            )
            self._append_audit_locked("RULE_SEEDED", seed.version, "", {"notes": seed.notes})

    def _insert_rule_row(self, rule: SpinRuleVersion) -> None:
        self._conn.execute(
            "INSERT INTO rule_versions (version, ref_temp_c, ref_visc_dl_g, dp_baseline_mpa, dp_scale_mpa, "
            "min_scale_guard, base_lr, l2_decay, clip_norm, warn_dp_z, replace_pack_dp_z, outlier_shard_ratio, "
            "notes, created_at_iso) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                rule.version, str(rule.ref_temp_c), str(rule.ref_visc_dl_g), str(rule.dp_baseline_mpa),
                str(rule.dp_scale_mpa), str(rule.min_scale_guard), str(rule.base_lr), str(rule.l2_decay),
                str(rule.clip_norm), str(rule.warn_dp_z), str(rule.replace_pack_dp_z),
                str(rule.outlier_shard_ratio), rule.notes, rule.created_at_iso or _utc_now(),
            ),
        )

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> SpinRuleVersion:
        return SpinRuleVersion(
            version=int(row["version"]), ref_temp_c=Decimal(row["ref_temp_c"]),
            ref_visc_dl_g=Decimal(row["ref_visc_dl_g"]), dp_baseline_mpa=Decimal(row["dp_baseline_mpa"]),
            dp_scale_mpa=Decimal(row["dp_scale_mpa"]), min_scale_guard=Decimal(row["min_scale_guard"]),
            base_lr=Decimal(row["base_lr"]), l2_decay=Decimal(row["l2_decay"]),
            clip_norm=Decimal(row["clip_norm"]), warn_dp_z=Decimal(row["warn_dp_z"]),
            replace_pack_dp_z=Decimal(row["replace_pack_dp_z"]),
            outlier_shard_ratio=Decimal(row["outlier_shard_ratio"]),
            notes=str(row["notes"]), created_at_iso=str(row["created_at_iso"]),
        )

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row, replayed: bool = False) -> BatchCheckpoint:
        return BatchCheckpoint(
            batch_id=str(row["batch_id"]), rule_version=int(row["rule_version"]),
            step_index=int(row["step_index"]), payload_digest=str(row["payload_digest"]),
            idempotency_key=str(row["idempotency_key"]), weights_json=str(row["weights_json"]),
            verdict_summary_json=str(row["verdict_summary_json"]), status=str(row["status"]),
            replayed=replayed, created_at_iso=str(row["created_at_iso"]),
        )

    def _append_audit_locked(self, event_type: str, rule_version: int, batch_id: str, detail: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT INTO audit_journal (event_type, rule_version, batch_id, detail_json, created_at_iso) "
            "VALUES (?, ?, ?, ?, ?)",
            (event_type, rule_version, batch_id, json.dumps(detail, sort_keys=True), _utc_now()),
        )

    def get_active_rule(self) -> SpinRuleVersion:
        row = self._conn.execute(
            """
            SELECT rv.* FROM rule_versions rv
            JOIN active_state ast ON ast.active_version = rv.version
            WHERE ast.singleton_id = 1
            """
        ).fetchone()
        if row is None:
            raise VersionNotFoundError("no active rule version configured")
        return self._row_to_rule(row)

    def get_rule(self, version: int) -> SpinRuleVersion:
        row = self._conn.execute("SELECT * FROM rule_versions WHERE version = ?", (version,)).fetchone()
        if row is None:
            raise VersionNotFoundError(f"rule version {version} not found")
        return self._row_to_rule(row)

    def publish_rule_version(
        self, expected_current_version: int, rule_updates: dict[str, Any], notes: str = ""
    ) -> SpinRuleVersion:
        with self._conn:
            cur_row = self._conn.execute(
                "SELECT active_version FROM active_state WHERE singleton_id = 1"
            ).fetchone()
            if cur_row is None or int(cur_row["active_version"]) != expected_current_version:
                actual = None if cur_row is None else int(cur_row["active_version"])
                raise OptimisticLockError(
                    f"expected active version {expected_current_version}, actual {actual}"
                )
            base = self.get_rule(expected_current_version)
            max_row = self._conn.execute("SELECT MAX(version) AS mv FROM rule_versions").fetchone()
            next_version = int(max_row["mv"]) + 1 if max_row and max_row["mv"] is not None else 1
            now = _utc_now()
            new_rule = SpinRuleVersion(
                version=next_version,
                ref_temp_c=Decimal(str(rule_updates.get("ref_temp_c", base.ref_temp_c))),
                ref_visc_dl_g=Decimal(str(rule_updates.get("ref_visc_dl_g", base.ref_visc_dl_g))),
                dp_baseline_mpa=Decimal(str(rule_updates.get("dp_baseline_mpa", base.dp_baseline_mpa))),
                dp_scale_mpa=Decimal(str(rule_updates.get("dp_scale_mpa", base.dp_scale_mpa))),
                min_scale_guard=Decimal(str(rule_updates.get("min_scale_guard", base.min_scale_guard))),
                base_lr=Decimal(str(rule_updates.get("base_lr", base.base_lr))),
                l2_decay=Decimal(str(rule_updates.get("l2_decay", base.l2_decay))),
                clip_norm=Decimal(str(rule_updates.get("clip_norm", base.clip_norm))),
                warn_dp_z=Decimal(str(rule_updates.get("warn_dp_z", base.warn_dp_z))),
                replace_pack_dp_z=Decimal(str(rule_updates.get("replace_pack_dp_z", base.replace_pack_dp_z))),
                outlier_shard_ratio=Decimal(
                    str(rule_updates.get("outlier_shard_ratio", base.outlier_shard_ratio))
                ),
                notes=notes or f"published from v{expected_current_version}",
                created_at_iso=now,
            )
            self._insert_rule_row(new_rule)
            self._conn.execute(
                "UPDATE active_state SET active_version = ?, updated_at_iso = ? WHERE singleton_id = 1",
                (new_rule.version, now),
            )
            self._append_audit_locked(
                "RULE_PUBLISHED", new_rule.version, "", {"from_version": expected_current_version}
            )
            return new_rule

    def assert_batch_allowed(self, batch_id: str, rule_version: int) -> SpinRuleVersion:
        frozen = self._conn.execute(
            "SELECT reason FROM frozen_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if frozen is not None:
            raise StaleBatchFrozenError(f"batch {batch_id} is frozen: {frozen['reason']}")
        active = self.get_active_rule()
        if rule_version != active.version:
            raise StaleBatchFrozenError(
                f"batch {batch_id} pinned to stale rule v{rule_version}, active is v{active.version}"
            )
        return active

    def is_batch_frozen(self, batch_id: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM frozen_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        return row is not None

    def freeze_batch(self, batch_id: str, rule_version: int, reason: str) -> None:
        with self._conn:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO frozen_batches (batch_id, rule_version, reason, frozen_at_iso)
                VALUES (?, ?, ?, ?)
                """,
                (batch_id, rule_version, reason, _utc_now()),
            )
            self._append_audit_locked("BATCH_FROZEN", rule_version, batch_id, {"reason": reason})

    def record_batch_checkpoint(
        self,
        batch_id: str,
        rule_version: int,
        step_index: int,
        payload_digest: str,
        idempotency_key: str,
        weights_json: str,
        verdict_summary_json: str,
    ) -> BatchCheckpoint:
        with self._conn:
            existing_key = self._conn.execute(
                "SELECT * FROM batch_checkpoints WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if existing_key is not None:
                if str(existing_key["payload_digest"]) != payload_digest or str(existing_key["batch_id"]) != batch_id:
                    raise IdempotencyConflictError(
                        f"idempotency_key {idempotency_key} already bound to a different batch payload"
                    )
                return self._row_to_checkpoint(existing_key, replayed=True)

            existing_batch = self._conn.execute(
                "SELECT * FROM batch_checkpoints WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if existing_batch is not None:
                raise IdempotencyConflictError(
                    f"batch_id {batch_id} already committed with a different idempotency_key"
                )

            self.assert_batch_allowed(batch_id, rule_version)
            now = _utc_now()
            self._conn.execute(
                "INSERT INTO batch_checkpoints (batch_id, rule_version, step_index, payload_digest, "
                "idempotency_key, weights_json, verdict_summary_json, status, created_at_iso) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?)",
                (batch_id, rule_version, step_index, payload_digest, idempotency_key, weights_json, verdict_summary_json, now),
            )
            self._append_audit_locked("BATCH_COMMITTED", rule_version, batch_id, {"step_index": step_index, "idempotency_key": idempotency_key})
            row = self._conn.execute("SELECT * FROM batch_checkpoints WHERE batch_id = ?", (batch_id,)).fetchone()
            return self._row_to_checkpoint(row, replayed=False)

    def rollback_to_version(self, target_version: int, expected_current_version: int, reason: str = "operator rollback") -> RollbackReceipt:
        with self._conn:
            cur_row = self._conn.execute("SELECT active_version FROM active_state WHERE singleton_id = 1").fetchone()
            if cur_row is None or int(cur_row["active_version"]) != expected_current_version:
                actual = None if cur_row is None else int(cur_row["active_version"])
                raise OptimisticLockError(f"rollback lock mismatch: expected v{expected_current_version}, actual v{actual}")
            if self._conn.execute("SELECT 1 FROM rule_versions WHERE version = ?", (target_version,)).fetchone() is None:
                raise VersionNotFoundError(f"target rollback version {target_version} does not exist")

            stale_rows = self._conn.execute(
                "SELECT batch_id, rule_version FROM batch_checkpoints WHERE rule_version > ? AND status = 'COMMITTED' ORDER BY created_at_iso ASC",
                (target_version,),
            ).fetchall()
            frozen_ids: list[str] = []
            now = _utc_now()
            for row in stale_rows:
                bid, rver = str(row["batch_id"]), int(row["rule_version"])
                self._conn.execute("UPDATE batch_checkpoints SET status = 'RETRACTED' WHERE batch_id = ?", (bid,))
                self._conn.execute(
                    "INSERT OR REPLACE INTO frozen_batches (batch_id, rule_version, reason, frozen_at_iso) VALUES (?, ?, ?, ?)",
                    (bid, rver, f"retracted on rollback v{expected_current_version}->v{target_version}: {reason}", now),
                )
                frozen_ids.append(bid)

            self._conn.execute("UPDATE active_state SET active_version = ?, updated_at_iso = ? WHERE singleton_id = 1", (target_version, now))
            valid_ckpt = self._conn.execute(
                "SELECT weights_json, step_index FROM batch_checkpoints WHERE rule_version <= ? AND status = 'COMMITTED' ORDER BY step_index DESC, created_at_iso DESC LIMIT 1",
                (target_version,),
            ).fetchone()
            restored_weights = str(valid_ckpt["weights_json"]) if valid_ckpt else "{}"
            restored_step = int(valid_ckpt["step_index"]) if valid_ckpt else 0
            self._append_audit_locked(
                "RULE_ROLLED_BACK", target_version, "",
                {"from_version": expected_current_version, "to_version": target_version, "frozen_batch_ids": frozen_ids, "reason": reason},
            )
            return RollbackReceipt(
                from_version=expected_current_version, to_version=target_version, reason=reason,
                frozen_batch_ids=tuple(frozen_ids), restored_weights_json=restored_weights, restored_step_index=restored_step,
            )

    def get_latest_valid_checkpoint(self, max_rule_version: int | None = None) -> BatchCheckpoint | None:
        if max_rule_version is None:
            row = self._conn.execute(
                "SELECT * FROM batch_checkpoints WHERE status = 'COMMITTED' ORDER BY step_index DESC, created_at_iso DESC LIMIT 1"
            ).fetchone()
        else:
            row = self._conn.execute(
                "SELECT * FROM batch_checkpoints WHERE status = 'COMMITTED' AND rule_version <= ? ORDER BY step_index DESC, created_at_iso DESC LIMIT 1",
                (max_rule_version,),
            ).fetchone()
        return None if row is None else self._row_to_checkpoint(row)

    def get_policy_snapshot(self) -> PolicySnapshot:
        active = self.get_active_rule()
        latest = self.get_latest_valid_checkpoint(active.version)
        frozen_cnt = int(self._conn.execute("SELECT COUNT(*) FROM frozen_batches").fetchone()[0])
        committed_cnt = int(self._conn.execute("SELECT COUNT(*) FROM batch_checkpoints WHERE status = 'COMMITTED'").fetchone()[0])
        return PolicySnapshot(active_rule=active, latest_checkpoint=latest, frozen_batch_count=frozen_cnt, committed_batch_count=committed_cnt)

    def list_audit_events(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM audit_journal ORDER BY entry_id DESC LIMIT ?", (max(1, limit),)).fetchall()
        return [
            {"entry_id": int(r["entry_id"]), "event_type": str(r["event_type"]), "rule_version": int(r["rule_version"]),
             "batch_id": str(r["batch_id"]), "detail": json.loads(str(r["detail_json"])), "created_at_iso": str(r["created_at_iso"])}
            for r in rows
        ]

    def append_audit_event(self, event_type: str, rule_version: int, batch_id: str, detail: dict[str, Any]) -> None:
        with self._conn:
            self._append_audit_locked(event_type, rule_version, batch_id, detail)

    def list_checkpoints(self, limit: int = 50) -> list[BatchCheckpoint]:
        rows = self._conn.execute("SELECT * FROM batch_checkpoints ORDER BY step_index DESC, created_at_iso DESC LIMIT ?", (max(1, limit),)).fetchall()
        return [self._row_to_checkpoint(row) for row in rows]

    def get_checkpoint_by_key(self, idempotency_key: str) -> BatchCheckpoint | None:
        row = self._conn.execute("SELECT * FROM batch_checkpoints WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
        return None if row is None else self._row_to_checkpoint(row, replayed=True)
