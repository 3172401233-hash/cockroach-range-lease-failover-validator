"""Command-line entry point for the range lease failover validator."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Optional

from .acceptance import run_validation
from .scenario import run_narrative


def parse_seeds(value: Optional[str]) -> list[int]:
    if not value:
        return []
    return [int(part.strip()) for part in value.split(",") if part.strip()]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m range_lease_failover",
        description="Run deterministic CockroachDB-style range lease failover validation.",
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="campaign",
        choices=("campaign", "narrative"),
        help="campaign runs narratives plus randomized chaos; narrative prints one timeline",
    )
    parser.add_argument("--quick", action="store_true", help="use one seed and a short chaos campaign")
    parser.add_argument("--full", action="store_true", help="run the full deterministic seed set")
    parser.add_argument("--seeds", default="", help="comma-separated deterministic seeds")
    parser.add_argument("--steps", type=int, default=0, help="chaos steps per seed")
    parser.add_argument("--output-dir", default="artifacts", help="directory for JSON reports")
    parser.add_argument("--output", default="", help="write full JSON report to this path instead of artifacts/")
    parser.add_argument("--fail-on-failure", action="store_true", help="exit with status 1 when gates fail")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if args.command == "narrative":
        seeds = parse_seeds(args.seeds)
        report = run_narrative(seeds[0] if seeds else 82299)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["passed"] and report["audit"]["ok"] else 1

    quick = args.quick or not args.full
    seeds = parse_seeds(args.seeds) or None
    report = run_validation(
        quick=quick,
        seeds=seeds,
        steps=args.steps or None,
        output_dir=args.output_dir,
        write=not args.output,
    )

    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, ensure_ascii=False)
            handle.write("\n")

    gates = report["gates"]
    print("Cockroach range lease failover validator")
    print(f"  passed: {gates['passed']}")
    print(f"  quick: {report['quick']} seeds: {report['seeds']} steps/seed: {report['chaos_steps_per_seed']}")
    print(f"  elapsed wall: {report['elapsed_wall_seconds']}s")
    print(f"  lost acknowledged txns: {gates['lost_confirmed_transactions']}")
    print(f"  duplicate application effects: {gates['duplicate_application_effects']}")
    print(f"  mapping/lease/closed/read violations: "
          f"{gates['unique_mapping_violations']}/{gates['lease_generation_violations']}/"
          f"{gates['closed_timestamp_violations']}/{gates['cross_generation_read_violations']}")
    print(f"  max recovery: {gates['max_recovery_ms']}ms / {gates['recovery_deadline_ms']}ms")
    print(f"  rejected dangerous attempts: {gates['dangerous_attempts_rejected']}")
    print(f"  legacy baseline violations reproduced: {gates['legacy_fault_reproduced']}")
    print(f"  bounds gate: {gates['bounds_gate_passed']}")
    if "report_path" in report:
        print(f"  report: {report['report_path']}")
    elif args.output:
        print(f"  report: {args.output}")

    if args.fail_on_failure and not gates["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
