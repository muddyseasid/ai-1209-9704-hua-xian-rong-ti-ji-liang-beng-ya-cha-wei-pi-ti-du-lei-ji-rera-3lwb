"""Ingestion, time-window indexing, future-horizon guarding, and micro-batch slicing."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Sequence

from spin_pump_reduce.spinneret_intake.contracts import (
    IntakeManifest,
    IntakeRejection,
    IntakeValidationError,
    MicroBatchSlice,
    PumpProbeReading,
)


class SpinneretIntakeService:
    """Validates raw metering-pump readings, prevents future-window leaks, and slices micro-batches."""

    def __init__(self, window_span_sec: int = 60) -> None:
        if window_span_sec <= 0:
            raise IntakeValidationError("window_span_sec must be positive")
        self._window_span_sec = int(window_span_sec)

    @property
    def window_span_sec(self) -> int:
        return self._window_span_sec

    def window_id_for_epoch(self, window_epoch: int) -> str:
        bucket = window_epoch // self._window_span_sec
        return f"W{bucket:06d}"

    def parse_reading(self, item: PumpProbeReading | dict[str, Any], default_seq: int = 0) -> PumpProbeReading:
        if isinstance(item, PumpProbeReading):
            reading = item
        elif isinstance(item, dict):
            try:
                reading = PumpProbeReading(
                    sample_id=str(item["sample_id"]).strip(),
                    beam_id=str(item["beam_id"]).strip(),
                    pump_slot=str(item["pump_slot"]).strip(),
                    window_epoch=int(item["window_epoch"]),
                    ingest_seq=int(item.get("ingest_seq", default_seq)),
                    inlet_mpa=float(item["inlet_mpa"]),
                    outlet_mpa=float(item["outlet_mpa"]),
                    melt_temp_c=float(item.get("melt_temp_c", 285.0)),
                    intrinsic_visc=float(item.get("intrinsic_visc", 0.64)),
                    shard_id=str(item.get("shard_id", "shard-0")).strip() or "shard-0",
                    is_padding=bool(item.get("is_padding", False)),
                    probe_status=str(item.get("probe_status", "OK")).strip() or "OK",
                    weight_hint=float(item.get("weight_hint", 1.0)),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise IntakeValidationError(f"invalid reading payload: {exc}") from exc
        else:
            raise IntakeValidationError(f"unsupported reading type: {type(item).__name__}")

        if not reading.sample_id or not reading.beam_id or not reading.pump_slot:
            raise IntakeValidationError("sample_id, beam_id, and pump_slot must be non-empty")
        if reading.window_epoch < 0:
            raise IntakeValidationError("window_epoch must be non-negative")
        return reading

    def compute_payload_digest(self, readings: Sequence[PumpProbeReading]) -> str:
        canonical = [
            [
                r.sample_id,
                r.beam_id,
                r.pump_slot,
                r.window_epoch,
                r.inlet_mpa,
                r.outlet_mpa,
                r.melt_temp_c,
                r.intrinsic_visc,
                r.shard_id,
                r.is_padding,
                r.probe_status,
                r.weight_hint,
            ]
            for r in sorted(readings, key=lambda x: x.canonical_sort_key())
        ]
        encoded = json.dumps(canonical, separators=(",", ":"), sort_keys=True).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def ingest_readings(
        self,
        raw_items: Sequence[PumpProbeReading | dict[str, Any]],
        batch_id: str,
        micro_batch_size: int = 8,
        current_watermark_epoch: int | None = None,
        preserve_order: bool = True,
    ) -> IntakeManifest:
        clean_batch_id = batch_id.strip()
        if not clean_batch_id:
            raise IntakeValidationError("batch_id must be non-empty")
        if micro_batch_size <= 0:
            raise IntakeValidationError("micro_batch_size must be positive")

        parsed = [self.parse_reading(item, idx) for idx, item in enumerate(raw_items)]
        accepted: list[PumpProbeReading] = []
        deferred: list[IntakeRejection] = []

        for reading in parsed:
            if current_watermark_epoch is not None and reading.window_epoch > current_watermark_epoch:
                deferred.append(
                    IntakeRejection(
                        sample_id=reading.sample_id,
                        reason="future_window_epoch",
                        window_epoch=reading.window_epoch,
                    )
                )
                continue
            accepted.append(reading)

        ordered = list(accepted) if preserve_order else sorted(accepted, key=lambda r: r.canonical_sort_key())
        padding_count = sum(1 for r in ordered if r.is_padding)
        window_ids = tuple(sorted({self.window_id_for_epoch(r.window_epoch) for r in ordered}))
        digest = self.compute_payload_digest(ordered)

        slices: list[MicroBatchSlice] = []
        if ordered:
            total_slices = (len(ordered) + micro_batch_size - 1) // micro_batch_size
            for s_idx in range(total_slices):
                chunk = tuple(ordered[s_idx * micro_batch_size : (s_idx + 1) * micro_batch_size])
                dominant_window = self.window_id_for_epoch(chunk[0].window_epoch)
                slices.append(
                    MicroBatchSlice(
                        batch_id=clean_batch_id,
                        slice_index=s_idx,
                        total_slices=total_slices,
                        window_id=dominant_window,
                        readings=chunk,
                        padding_slots=sum(1 for r in chunk if r.is_padding),
                    )
                )

        return IntakeManifest(
            batch_id=clean_batch_id,
            payload_digest=digest,
            total_received=len(parsed),
            accepted_count=len(ordered),
            padding_count=padding_count,
            deferred_future_count=len(deferred),
            slices=tuple(slices),
            accepted_readings=tuple(ordered),
            deferred_rejections=tuple(deferred),
            window_ids=window_ids,
        )

    def partition_by_shard(
        self, readings: Sequence[PumpProbeReading]
    ) -> dict[str, tuple[PumpProbeReading, ...]]:
        grouped: dict[str, list[PumpProbeReading]] = {}
        for reading in readings:
            grouped.setdefault(reading.shard_id, []).append(reading)
        return {shard: tuple(items) for shard, items in sorted(grouped.items())}
