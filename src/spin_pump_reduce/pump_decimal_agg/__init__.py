"""Public facade for high-precision canonical Decimal pump reduction."""

from spin_pump_reduce.pump_decimal_agg.contracts import (
    BatchReductionResult,
    PumpAggregateEntry,
    PumpChannelKey,
    ReductionVersionConflictError,
)
from spin_pump_reduce.pump_decimal_agg.service import PumpDecimalAggregator

__all__ = [
    "BatchReductionResult",
    "PumpAggregateEntry",
    "PumpChannelKey",
    "PumpDecimalAggregator",
    "ReductionVersionConflictError",
]
