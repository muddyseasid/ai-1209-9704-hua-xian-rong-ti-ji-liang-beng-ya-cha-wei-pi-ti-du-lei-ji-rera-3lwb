"""Public facade for spinning manifold metering-pump batch ingestion."""

from spin_pump_reduce.spinneret_intake.contracts import (
    IntakeManifest,
    IntakeRejection,
    IntakeValidationError,
    MicroBatchSlice,
    PumpProbeReading,
)
from spin_pump_reduce.spinneret_intake.service import SpinneretIntakeService

__all__ = [
    "IntakeManifest",
    "IntakeRejection",
    "IntakeValidationError",
    "MicroBatchSlice",
    "PumpProbeReading",
    "SpinneretIntakeService",
]
