"""Command-line interface for spin manifold pressure reduction, fault replay, bench, and HTTP API."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from spin_pump_reduce.http_api import create_http_server, default_db_path
from spin_pump_reduce.melt_fuzz_bench.service import MeltFuzzBenchRunner
from spin_pump_reduce.pump_reconcile_log.service import PumpReconcileService
from spin_pump_reduce.segment_replay.verification import run_segment_replay_verification
from spin_pump_reduce.spin_version_store.service import SpinVersionStore


def run_demo() -> dict[str, object]:
    runner = MeltFuzzBenchRunner()
    readings = runner.generate_synthetic_readings(24, seed=42, include_padding=True, include_sentinels=True)
    store = SpinVersionStore(":memory:")
    try:
        service = PumpReconcileService(store)
        report = service.process_batch(
            batch_id="demo-manifold-001",
            raw_readings=readings,
            idempotency_key="demo-key-001",
            micro_batch_size=6,
            current_watermark_epoch=1320,
        )
        state = service.get_state_summary()
        return {
            "command": "demo",
            "report": report.to_dict(),
            "state": state,
        }
    finally:
        store.close()


def run_bench(items: int, batch_size: int) -> dict[str, object]:
    runner = MeltFuzzBenchRunner()
    res = runner.run_linear_benchmark(items=items, batch_size=batch_size)
    return {"command": "bench", "result": res.to_dict()}


def run_fault_replay(seed: int = 42) -> dict[str, object]:
    runner = MeltFuzzBenchRunner()
    summary = runner.run_fault_replay(seed=seed)
    return {"command": "fault-replay", "summary": summary.to_dict()}


def run_segment_replay(seed: int = 42, pumps: int = 1000, segments: int = 20) -> dict[str, object]:
    report = run_segment_replay_verification(seed=seed, pumps=pumps, segment_count=segments)
    return {"command": "segment-replay", "report": report.to_dict()}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="spin_pump_reduce",
        description="Spinning manifold metering-pump pressure micro-batch reduction CLI",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("demo", help="Run end-to-end spinning manifold batch reduction demo")

    bench_p = sub.add_parser("bench", help="Run linear throughput and tracemalloc memory benchmark")
    bench_p.add_argument("--items", type=int, default=1500, help="Total synthetic readings")
    bench_p.add_argument("--batch-size", type=int, default=50, help="Micro-batch size")

    replay_p = sub.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Run 5-way equivalence and fault-replay verification",
    )
    replay_p.add_argument("--seed", type=int, default=42, help="Deterministic PRNG seed")

    segment_p = sub.add_parser(
        "segment-replay",
        aliases=["segments", "seg-replay"],
        help="Verify segmented retransmission parity, alert timing, rollback voiding, and 2x perf",
    )
    segment_p.add_argument("--seed", type=int, default=42, help="Deterministic PRNG seed")
    segment_p.add_argument("--pumps", type=int, default=1000, help="Thousand-level pump roster size")
    segment_p.add_argument("--segments", type=int, default=20, help="Segment count for the perf continuation")

    serve_p = sub.add_parser("serve", help="Start HTTP API server")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    serve_p.add_argument("--db-path", default=None, help="SQLite WAL database path")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.subcommand == "demo":
        print(json.dumps(run_demo(), ensure_ascii=False, indent=2))
        return 0
    if args.subcommand == "bench":
        print(json.dumps(run_bench(args.items, args.batch_size), ensure_ascii=False, indent=2))
        return 0
    if args.subcommand in ("fault-replay", "fuzz"):
        output = run_fault_replay(seed=args.seed)
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0 if output["summary"]["all_passed"] else 1
    if args.subcommand in ("segment-replay", "segments", "seg-replay"):
        output = run_segment_replay(seed=args.seed, pumps=args.pumps, segments=args.segments)
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0 if output["report"]["all_passed"] else 1
    if args.subcommand == "serve":
        db = args.db_path or default_db_path()
        server, app = create_http_server(host=args.host, port=args.port, db_path=db)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            app.close()
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
