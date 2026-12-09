"""Data contracts and domain errors for spin policy versioning and checkpoints."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal


class OptimisticLockError(RuntimeError):
    """Raised when a rule publish or rollback fails expected-version verification."""


class StaleBatchFrozenError(RuntimeError):
    """Raised when a batch targets a retracted or frozen rule version."""


class IdempotencyConflictError(RuntimeError):
    """Raised when an idempotency key is reused with a mismatched payload digest."""


class VersionNotFoundError(KeyError):
    """Raised when a requested rule version does not exist in the store."""


@dataclass(frozen=True)
class SpinRuleVersion:
    """Versioned spinning manifold scaling, accumulation, and pack-clog thresholds."""

    version: int
    ref_temp_c: Decimal
    ref_visc_dl_g: Decimal
    dp_baseline_mpa: Decimal
    dp_scale_mpa: Decimal
    min_scale_guard: Decimal
    base_lr: Decimal
    l2_decay: Decimal
    clip_norm: Decimal
    warn_dp_z: Decimal
    replace_pack_dp_z: Decimal
    outlier_shard_ratio: Decimal
    notes: str = ""
    created_at_iso: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "version": self.version,
            "ref_temp_c": str(self.ref_temp_c),
            "ref_visc_dl_g": str(self.ref_visc_dl_g),
            "dp_baseline_mpa": str(self.dp_baseline_mpa),
            "dp_scale_mpa": str(self.dp_scale_mpa),
            "min_scale_guard": str(self.min_scale_guard),
            "base_lr": str(self.base_lr),
            "l2_decay": str(self.l2_decay),
            "clip_norm": str(self.clip_norm),
            "warn_dp_z": str(self.warn_dp_z),
            "replace_pack_dp_z": str(self.replace_pack_dp_z),
            "outlier_shard_ratio": str(self.outlier_shard_ratio),
            "notes": self.notes,
            "created_at_iso": self.created_at_iso,
        }


@dataclass(frozen=True)
class BatchCheckpoint:
    """Persisted checkpoint snapshot produced at the end of a committed batch."""

    batch_id: str
    rule_version: int
    step_index: int
    payload_digest: str
    idempotency_key: str
    weights_json: str
    verdict_summary_json: str
    status: str
    replayed: bool = False
    created_at_iso: str = ""


@dataclass(frozen=True)
class RollbackReceipt:
    """Outcome of rolling back the active rule version and freezing stale batches."""

    from_version: int
    to_version: int
    reason: str
    frozen_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    restored_weights_json: str = "{}"
    restored_step_index: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "from_version": self.from_version,
            "to_version": self.to_version,
            "reason": self.reason,
            "frozen_batch_ids": list(self.frozen_batch_ids),
            "restored_weights_json": self.restored_weights_json,
            "restored_step_index": self.restored_step_index,
        }


@dataclass(frozen=True)
class PolicySnapshot:
    """Current version store state snapshot for cross-module coordination."""

    active_rule: SpinRuleVersion
    latest_checkpoint: BatchCheckpoint | None
    frozen_batch_count: int
    committed_batch_count: int
