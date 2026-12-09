"""Contracts for spinning manifold metering-pump pressure batch ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field


class IntakeValidationError(ValueError):
    """Raised when an ingested metering-pump payload violates structural rules."""


@dataclass(frozen=True)
class PumpProbeReading:
    """Single metering-pump inlet/outlet differential pressure observation."""

    sample_id: str
    beam_id: str
    pump_slot: str
    window_epoch: int
    ingest_seq: int
    inlet_mpa: float
    outlet_mpa: float
    melt_temp_c: float
    intrinsic_visc: float
    shard_id: str = "shard-0"
    is_padding: bool = False
    probe_status: str = "OK"
    weight_hint: float = 1.0

    def canonical_sort_key(self) -> tuple[int, str, str, str, int]:
        return (self.window_epoch, self.beam_id, self.pump_slot, self.sample_id, self.ingest_seq)


@dataclass(frozen=True)
class IntakeRejection:
    """Record describing a deferred or structurally rejected probe reading."""

    sample_id: str
    reason: str
    window_epoch: int


@dataclass(frozen=True)
class MicroBatchSlice:
    """Micro-batch slice assigned to a window and deterministic slice index."""

    batch_id: str
    slice_index: int
    total_slices: int
    window_id: str
    readings: tuple[PumpProbeReading, ...]
    padding_slots: int


@dataclass(frozen=True)
class IntakeManifest:
    """Complete ingestion result containing micro-batch slices and window diagnostics."""

    batch_id: str
    payload_digest: str
    total_received: int
    accepted_count: int
    padding_count: int
    deferred_future_count: int
    slices: tuple[MicroBatchSlice, ...]
    accepted_readings: tuple[PumpProbeReading, ...]
    deferred_rejections: tuple[IntakeRejection, ...] = field(default_factory=tuple)
    window_ids: tuple[str, ...] = field(default_factory=tuple)
