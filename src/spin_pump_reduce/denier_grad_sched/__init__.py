"""Public facade for micro-batch gradient accumulation and versioned decay schedules."""

from spin_pump_reduce.denier_grad_sched.contracts import (
    AccumulatedBufferState,
    DecayWeightVector,
    GradientScheduleError,
    GradientStepReceipt,
)
from spin_pump_reduce.denier_grad_sched.service import DenierGradScheduler

__all__ = [
    "AccumulatedBufferState",
    "DecayWeightVector",
    "DenierGradScheduler",
    "GradientScheduleError",
    "GradientStepReceipt",
]
