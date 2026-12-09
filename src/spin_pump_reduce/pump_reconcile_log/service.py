"""End-to-end manifold batch reconciliation, parity verification, and rollback sync."""

from __future__ import annotations

import json
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from typing import TYPE_CHECKING, Any, Sequence

from spin_pump_reduce.denier_grad_sched.service import DenierGradScheduler
from spin_pump_reduce.melt_scale_guard.contracts import GuardedPumpSample
from spin_pump_reduce.melt_scale_guard.service import MeltScaleGuard
from spin_pump_reduce.pack_clog_gate.service import PackClogGate
from spin_pump_reduce.pump_decimal_agg.contracts import BatchReductionResult
from spin_pump_reduce.pump_decimal_agg.service import PumpDecimalAggregator
from spin_pump_reduce.pump_reconcile_log.contracts import (
    BatchParitySummary,
    PipelineExecutionReport,
    ReconciliationMismatchError,
)
from spin_pump_reduce.spin_version_store.contracts import (
    IdempotencyConflictError,
    RollbackReceipt,
)
from spin_pump_reduce.spin_version_store.service import SpinVersionStore
from spin_pump_reduce.spinneret_intake.contracts import PumpProbeReading
from spin_pump_reduce.spinneret_intake.service import SpinneretIntakeService

if TYPE_CHECKING:
    from spin_pump_reduce.segment_replay.contracts import (
        PublicationPolicy,
        SegmentDelivery,
        SegmentSettlement,
    )
    from spin_pump_reduce.segment_replay.service import SegmentReplayCoordinator

_ZERO = Decimal("0")
_QUANT_15 = Decimal("0.000000000000001")
_PARITY_TOL = Decimal("0.000000000001")


class PumpReconcileService:
    """Coordinates intake, scaling, reduction, gradient update, clog gating, and audit persistence."""

    def __init__(
        self,
        version_store: SpinVersionStore,
        window_span_sec: int = 60,
    ) -> None:
        self._store = version_store
        self._intake = SpinneretIntakeService(window_span_sec=window_span_sec)
        self._guard = MeltScaleGuard(version_store=version_store, window_span_sec=window_span_sec)
        self._agg = PumpDecimalAggregator(version_store=version_store)
        latest = version_store.get_latest_valid_checkpoint()
        init_weights_json = latest.weights_json if latest else "{}"
        init_step = latest.step_index if latest else 0
        self._sched = DenierGradScheduler(version_store=version_store)
        self._sched.restore_checkpoint_state(init_weights_json, init_step)
        self._gate = PackClogGate(version_store=version_store)
        self._segment_coordinator: SegmentReplayCoordinator | None = None

    @property
    def store(self) -> SpinVersionStore:
        return self._store

    @property
    def scheduler(self) -> DenierGradScheduler:
        return self._sched

    def segment_coordinator(
        self, policy: PublicationPolicy | dict[str, Any] | None = None
    ) -> SegmentReplayCoordinator:
        """Return the process-wide segmented-session coordinator for this service.

        The coordinator is created lazily so the core batch path stays independent
        of the optional segmented-replay subsystem. ``policy`` is only used when the
        coordinator is first constructed; individual sessions may carry their own
        :class:`~spin_pump_reduce.segment_replay.contracts.PublicationPolicy`.
        """
        if self._segment_coordinator is None:
            from spin_pump_reduce.segment_replay.service import SegmentReplayCoordinator

            self._segment_coordinator = SegmentReplayCoordinator(self, policy=policy)
        return self._segment_coordinator

    def open_box_session(self, **kwargs: Any) -> Any:
        """Open a segmented whole-box continuation session (see coordinator)."""
        return self.segment_coordinator().open_session(**kwargs)

    def submit_box_segment(self, session_id: str, delivery: SegmentDelivery | dict[str, Any]) -> Any:
        """Submit one fault-prone segment to a segmented box session."""
        return self.segment_coordinator().submit_segment(session_id, delivery)

    def preview_box_alert(self, session_id: str, **kwargs: Any) -> Any:
        """Evaluate the coverage-aware publication timing for a box session."""
        return self.segment_coordinator().preview_publication(session_id, **kwargs)

    def evaluate_box_alert(self, session_id: str, **kwargs: Any) -> Any:
        """Evaluate and possibly emit the box alert publication decision."""
        return self.segment_coordinator().evaluate_alert(session_id, **kwargs)

    def complete_box_session(
        self, session_id: str, **kwargs: Any
    ) -> SegmentSettlement:
        """Settle a segmented box session through the direct reconciliation path."""
        return self.segment_coordinator().complete_session(session_id, **kwargs)

    def compute_parity(
        self,
        guarded_samples: Sequence[GuardedPumpSample],
        reduction: BatchReductionResult,
        total_received: int,
        accepted_count: int,
        deferred_future_count: int,
    ) -> BatchParitySummary:
        with localcontext() as ctx:
            ctx.prec = 50
            ctx.rounding = ROUND_HALF_EVEN
            pre_scaled = _ZERO
            pre_centered = _ZERO
            valid_cnt = 0
            pad_cnt = 0
            sent_cnt = 0
            for s in guarded_samples:
                if s.is_padding:
                    pad_cnt += 1
                    continue
                if s.sentinel_isolated or not s.valid:
                    sent_cnt += 1
                    continue
                valid_cnt += 1
                pre_scaled += s.scaled_dp * s.effective_weight
                pre_centered += s.centered_dp_mpa * s.effective_weight
            scaled_diff = abs(pre_scaled - reduction.global_sum_scaled_dp).quantize(_QUANT_15)
            centered_diff = abs(pre_centered - reduction.global_sum_centered_dp).quantize(_QUANT_15)

        counts_match = (
            valid_cnt == reduction.total_valid_count
            and pad_cnt == reduction.total_padding_count
            and sent_cnt == reduction.total_sentinel_count
        )
        passed = counts_match and scaled_diff <= _PARITY_TOL and centered_diff <= _PARITY_TOL
        return BatchParitySummary(
            batch_id=reduction.batch_id,
            rule_version=reduction.rule_version,
            total_received=total_received,
            accepted_count=accepted_count,
            valid_count=valid_cnt,
            padding_zeroed_count=pad_cnt,
            sentinel_isolated_count=sent_cnt,
            deferred_future_count=deferred_future_count,
            pre_post_scaled_diff=scaled_diff,
            pre_post_centered_diff=centered_diff,
            parity_passed=passed,
            canonical_digest=reduction.canonical_digest,
        )

    def process_batch(
        self,
        batch_id: str,
        raw_readings: Sequence[PumpProbeReading | dict[str, Any]],
        idempotency_key: str,
        micro_batch_size: int = 8,
        current_watermark_epoch: int | None = None,
        rule_version: int | None = None,
    ) -> PipelineExecutionReport:
        manifest = self._intake.ingest_readings(
            raw_readings,
            batch_id=batch_id,
            micro_batch_size=micro_batch_size,
            current_watermark_epoch=current_watermark_epoch,
            preserve_order=True,
        )

        existing = self._store.get_checkpoint_by_key(idempotency_key)
        if existing is not None:
            if existing.payload_digest != manifest.payload_digest or existing.batch_id != manifest.batch_id:
                raise IdempotencyConflictError(
                    f"idempotency_key {idempotency_key} conflicts with committed batch {existing.batch_id}"
                )
            verdict_meta = json.loads(existing.verdict_summary_json)
            parity_meta = verdict_meta.get("parity", {})
            return PipelineExecutionReport(
                batch_id=existing.batch_id,
                rule_version=existing.rule_version,
                step_index=existing.step_index,
                replayed=True,
                overall_status=str(verdict_meta.get("overall_status", "NOMINAL")),
                replace_pack_slots=tuple(verdict_meta.get("replace_pack_slots", ())),
                warn_slots=tuple(verdict_meta.get("warn_slots", ())),
                quarantined_slots=tuple(verdict_meta.get("quarantined_slots", ())),
                parity=BatchParitySummary(
                    batch_id=existing.batch_id,
                    rule_version=existing.rule_version,
                    total_received=int(parity_meta.get("total_received", manifest.total_received)),
                    accepted_count=int(parity_meta.get("accepted_count", manifest.accepted_count)),
                    valid_count=int(parity_meta.get("valid_count", 0)),
                    padding_zeroed_count=int(parity_meta.get("padding_zeroed_count", 0)),
                    sentinel_isolated_count=int(parity_meta.get("sentinel_isolated_count", 0)),
                    deferred_future_count=int(parity_meta.get("deferred_future_count", 0)),
                    pre_post_scaled_diff=Decimal(str(parity_meta.get("pre_post_scaled_diff", "0"))),
                    pre_post_centered_diff=Decimal(str(parity_meta.get("pre_post_centered_diff", "0"))),
                    parity_passed=bool(parity_meta.get("parity_passed", True)),
                    canonical_digest=str(parity_meta.get("canonical_digest", "")),
                ),
                weights_json=existing.weights_json,
                effective_lr=str(verdict_meta.get("effective_lr", "0")),
                was_clipped=bool(verdict_meta.get("was_clipped", False)),
            )

        active_rule = self._sched.sync_with_store()
        target_version = active_rule.version if rule_version is None else int(rule_version)
        self._store.assert_batch_allowed(manifest.batch_id, target_version)

        all_guarded: list[GuardedPumpSample] = []
        slice_reductions: list[BatchReductionResult] = []
        self._sched.clear_accumulator()

        for slc in manifest.slices:
            guarded_slice = self._guard.guard_batch(
                slc.readings,
                batch_id=manifest.batch_id,
                rule_version=target_version,
                rule=active_rule,
            )
            all_guarded.extend(guarded_slice.samples)
            red = self._agg.reduce_samples(
                guarded_slice.samples,
                batch_id=manifest.batch_id,
                rule_version=target_version,
            )
            slice_reductions.append(red)
            self._sched.accumulate_micro_batch(red, rule=active_rule)

        if slice_reductions:
            merged_reduction = self._agg.merge_results(slice_reductions, batch_id=manifest.batch_id)
        else:
            merged_reduction = self._agg.reduce_samples((), batch_id=manifest.batch_id, rule_version=target_version)

        parity = self.compute_parity(
            all_guarded,
            merged_reduction,
            total_received=manifest.total_received,
            accepted_count=manifest.accepted_count,
            deferred_future_count=manifest.deferred_future_count,
        )
        if not parity.parity_passed:
            self._sched.clear_accumulator()
            raise ReconciliationMismatchError(
                f"parity check failed for batch {manifest.batch_id}: diff={parity.pre_post_scaled_diff}"
            )

        step_receipt = self._sched.finalize_step(manifest.batch_id, target_version, rule=active_rule)
        decision = self._gate.evaluate(merged_reduction, step_receipt.weights_after, rule=active_rule)

        verdict_summary = decision.to_summary_dict()
        verdict_summary["effective_lr"] = str(step_receipt.effective_lr)
        verdict_summary["was_clipped"] = step_receipt.was_clipped
        verdict_summary["parity"] = {
            "total_received": parity.total_received,
            "accepted_count": parity.accepted_count,
            "valid_count": parity.valid_count,
            "padding_zeroed_count": parity.padding_zeroed_count,
            "sentinel_isolated_count": parity.sentinel_isolated_count,
            "deferred_future_count": parity.deferred_future_count,
            "pre_post_scaled_diff": str(parity.pre_post_scaled_diff),
            "pre_post_centered_diff": str(parity.pre_post_centered_diff),
            "parity_passed": parity.parity_passed,
            "canonical_digest": parity.canonical_digest,
        }

        weights_json = step_receipt.weights_after.to_json()
        checkpoint = self._store.record_batch_checkpoint(
            batch_id=manifest.batch_id,
            rule_version=target_version,
            step_index=step_receipt.step_index,
            payload_digest=manifest.payload_digest,
            idempotency_key=idempotency_key,
            weights_json=weights_json,
            verdict_summary_json=json.dumps(verdict_summary, sort_keys=True),
        )
        self._store.append_audit_event(
            "BATCH_RECONCILED",
            target_version,
            manifest.batch_id,
            {
                "overall_status": decision.overall_status,
                "parity_passed": parity.parity_passed,
                "valid_count": parity.valid_count,
                "padding_zeroed_count": parity.padding_zeroed_count,
                "sentinel_isolated_count": parity.sentinel_isolated_count,
                "deferred_future_count": parity.deferred_future_count,
            },
        )
        return PipelineExecutionReport(
            batch_id=manifest.batch_id,
            rule_version=target_version,
            step_index=checkpoint.step_index,
            replayed=checkpoint.replayed,
            overall_status=decision.overall_status,
            replace_pack_slots=decision.replace_pack_slots,
            warn_slots=decision.warn_slots,
            quarantined_slots=decision.quarantined_slots,
            parity=parity,
            weights_json=weights_json,
            effective_lr=str(step_receipt.effective_lr),
            was_clipped=step_receipt.was_clipped,
        )

    def rollback_policy(
        self, target_version: int, expected_current_version: int, reason: str = "operator rollback"
    ) -> RollbackReceipt:
        receipt = self._store.rollback_to_version(target_version, expected_current_version, reason=reason)
        self._sched.restore_checkpoint_state(receipt.restored_weights_json, receipt.restored_step_index)
        if self._segment_coordinator is not None:
            # Old-version in-flight segmented sessions are voided atomically with the
            # rollback so stale segments can never be booked after the revert.
            self._segment_coordinator.handle_rollback(receipt)
        return receipt

    def get_state_summary(self) -> dict[str, Any]:
        snap = self._store.get_policy_snapshot()
        return {
            "active_rule": snap.active_rule.to_dict(),
            "step_index": self._sched.step_index,
            "weights_json": self._sched.weights.to_json(),
            "frozen_batch_count": snap.frozen_batch_count,
            "committed_batch_count": snap.committed_batch_count,
            "latest_checkpoint_batch_id": snap.latest_checkpoint.batch_id if snap.latest_checkpoint else None,
        }
