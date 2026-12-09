"""Public facade for 5-way equivalence verification, fault replay, and linear benchmarking."""

from spin_pump_reduce.melt_fuzz_bench.contracts import (
    BenchResult,
    EquivalenceReport,
    FaultReplaySummary,
    FaultScenarioResult,
)
from spin_pump_reduce.melt_fuzz_bench.service import MeltFuzzBenchRunner

__all__ = [
    "BenchResult",
    "EquivalenceReport",
    "FaultReplaySummary",
    "FaultScenarioResult",
    "MeltFuzzBenchRunner",
]
