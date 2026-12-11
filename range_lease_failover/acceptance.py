"""Campaign aggregation, gates, and JSON report output."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .campaign import run_chaos
from .model import RECOVERY_DEADLINE_MS
from .scenario import run_narrative
from .verifier import gate_summary


DEFAULT_SEEDS = (82299, 82300, 82301, 82302)
QUICK_SEEDS = (82299,)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _aggregate_resource_high(reports: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    high: dict[str, dict[str, int]] = {}
    for report in reports:
        resource_report = report.get("resource_report", {})
        accountant = resource_report.get("accountant", {})
        for resource, values in accountant.items():
            current = high.setdefault(
                resource,
                {"high_water_count": 0, "limit_count": int(values.get("limit_count", 0))},
            )
            current["high_water_count"] = max(current["high_water_count"], int(values.get("high_water_count", 0)))
            current["limit_count"] = int(values.get("limit_count", current["limit_count"]))
    return high


def aggregate_gates(
    narratives: list[dict[str, Any]],
    chaos_reports: list[dict[str, Any]],
) -> dict[str, Any]:
    audits = [narrative["audit"] for narrative in narratives] + [chaos["audit"] for chaos in chaos_reports]
    summary = gate_summary(audits)
    resource_high = _aggregate_resource_high([*narratives, *chaos_reports])
    bounds_gate = summary["bound_violations"] == 0 and all(
        item["high_water_count"] <= item["limit_count"] for item in resource_high.values()
    )
    timing_gate = summary["max_recovery_ms"] <= RECOVERY_DEADLINE_MS
    safety_gate = (
        summary["violation_count"] == 0
        and summary["lost_confirmed_transactions"] == 0
        and summary["duplicate_application_effects"] == 0
        and summary["mapping_violations"] == 0
        and summary["lease_violations"] == 0
        and summary["closed_violations"] == 0
        and summary["read_isolation_violations"] == 0
        and summary["recovery_violations"] == 0
    )
    narrative_passed = all(narrative["passed"] for narrative in narratives)
    chaos_passed = all(chaos["audit"]["ok"] for chaos in chaos_reports)
    legacy_reproduced = all(narrative["legacy_comparison"]["violation_count"] > 0 for narrative in narratives)
    rejected_attempts = sum(
        sum(1 for attempt in narrative["attempts"] if attempt["rejected"])
        for narrative in narratives
    )
    unaffected_operations = sum(
        narrative["metrics"].get("unaffected_successful_operations", 0)
        for narrative in narratives
    )

    gates = {
        "passed": bool(
            narrative_passed
            and chaos_passed
            and legacy_reproduced
            and timing_gate
            and safety_gate
            and bounds_gate
            and rejected_attempts >= 6
            and unaffected_operations >= 3
        ),
        "safe_narratives_passed": narrative_passed,
        "chaos_campaigns_passed": chaos_passed,
        "legacy_fault_reproduced": legacy_reproduced,
        "zero_lost_confirmed_transactions": summary["lost_confirmed_transactions"] == 0,
        "lost_confirmed_transactions": summary["lost_confirmed_transactions"],
        "zero_duplicate_application_effects": summary["duplicate_application_effects"] == 0,
        "duplicate_application_effects": summary["duplicate_application_effects"],
        "unique_mapping_violations": summary["mapping_violations"],
        "lease_generation_violations": summary["lease_violations"],
        "closed_timestamp_violations": summary["closed_violations"],
        "cross_generation_read_violations": summary["read_isolation_violations"],
        "recovery_violations": summary["recovery_violations"],
        "bound_violations": summary["bound_violations"],
        "audit_violation_count": summary["violation_count"],
        "max_recovery_ms": summary["max_recovery_ms"],
        "recovery_deadline_ms": RECOVERY_DEADLINE_MS,
        "recovery_timing_gate_passed": timing_gate,
        "safety_gate_passed": safety_gate,
        "bounds_gate_passed": bounds_gate,
        "dangerous_attempts_rejected": rejected_attempts,
        "unaffected_successful_operations": unaffected_operations,
        "resource_high_water": resource_high,
    }
    return gates


def run_validation(
    *,
    quick: bool = False,
    seeds: Optional[list[int]] = None,
    steps: Optional[int] = None,
    output_dir: str = "artifacts",
    write: bool = True,
) -> dict[str, Any]:
    started = time.perf_counter()
    seed_list = list(seeds or (QUICK_SEEDS if quick else DEFAULT_SEEDS))
    chaos_steps = steps if steps is not None else (35 if quick else 100)

    narratives = [run_narrative(seed) for seed in seed_list]
    chaos_reports = [run_chaos(seed, steps=chaos_steps) for seed in seed_list]
    gates = aggregate_gates(narratives, chaos_reports)

    report = {
        "schema": "cockroach-range-lease-failover-validator/v1",
        "generated_at_utc": _utc_now(),
        "quick": quick,
        "seeds": seed_list,
        "chaos_steps_per_seed": chaos_steps,
        "elapsed_wall_seconds": round(time.perf_counter() - started, 3),
        "gates": gates,
        "narratives": narratives,
        "chaos_campaigns": chaos_reports,
    }
    if write:
        report["report_path"] = str(write_report(report, output_dir))
    return report


def write_report(report: dict[str, Any], output_dir: str = "artifacts") -> Path:
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    report_path = directory / "range-lease-failover-report.json"
    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    summary = {
        "passed": report["gates"]["passed"],
        "quick": report["quick"],
        "seeds": report["seeds"],
        "gates": report["gates"],
        "report": str(report_path.resolve()),
        "generated_at_utc": report["generated_at_utc"],
    }
    (directory / "result.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report_path
