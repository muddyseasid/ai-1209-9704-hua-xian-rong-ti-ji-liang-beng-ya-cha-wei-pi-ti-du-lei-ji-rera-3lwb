"""Contracts for 5-way reduction equivalence verification and linear benchmarks."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class EquivalenceReport:
    """Comparison across single-item, micro-batch, full-batch, permuted, and sharded topologies."""

    all_equal: bool
    max_sum_diff: Decimal
    max_weight_diff: Decimal
    verdicts_match: bool
    canonical_digests: dict[str, str]
    mode_valid_counts: dict[str, int]

    def to_dict(self) -> dict[str, object]:
        return {
            "all_equal": self.all_equal,
            "max_sum_diff": str(self.max_sum_diff),
            "max_weight_diff": str(self.max_weight_diff),
            "verdicts_match": self.verdicts_match,
            "canonical_digests": dict(self.canonical_digests),
            "mode_valid_counts": dict(self.mode_valid_counts),
        }


@dataclass(frozen=True)
class FaultScenarioResult:
    """Result for one adversarial fault-replay verification case."""

    name: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class FaultReplaySummary:
    """Aggregate report for 5-way equivalence and fault-replay scenarios."""

    all_passed: bool
    equivalence: EquivalenceReport
    scenarios: tuple[FaultScenarioResult, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "all_passed": self.all_passed,
            "equivalence": self.equivalence.to_dict(),
            "scenarios": [
                {"name": s.name, "passed": s.passed, "detail": s.detail}
                for s in self.scenarios
            ],
        }


@dataclass(frozen=True)
class BenchResult:
    """Throughput, P95 latency, tracemalloc memory, and linear scaling diagnostics."""

    items: int
    batch_size: int
    batches: int
    elapsed_ms: float
    throughput_items_per_sec: float
    p95_batch_ms: float
    peak_memory_kib: float
    scaling_ratio_2n_over_n: float

    def to_dict(self) -> dict[str, object]:
        return {
            "items": self.items,
            "batch_size": self.batch_size,
            "batches": self.batches,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_items_per_sec": round(self.throughput_items_per_sec, 2),
            "p95_batch_ms": round(self.p95_batch_ms, 4),
            "peak_memory_kib": round(self.peak_memory_kib, 2),
            "scaling_ratio_2n_over_n": round(self.scaling_ratio_2n_over_n, 3),
        }
