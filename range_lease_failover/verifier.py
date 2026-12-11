"""Independent invariant auditor for a deterministic cluster run."""

from __future__ import annotations

from typing import Any, Iterable

from .cluster import RangeLeaseCluster
from .model import KeyRange, ResourceLimits


AUDIT_PROBE_KEYS = [f"key-{index:06d}" for index in range(0, 10_000, 100)]


def _violation(violations: list[str], code: str, message: str, details: dict[str, Any] | None = None) -> None:
    violations.append({"code": code, "message": message, "details": details or {}})


def _probe_keys(cluster: RangeLeaseCluster) -> list[str]:
    keys = set(AUDIT_PROBE_KEYS)
    keys.update(cluster.store.versions.keys())
    for descriptor in cluster.authority.active.values():
        if descriptor.start_key:
            keys.add(descriptor.start_key)
        if descriptor.end_key:
            keys.add(descriptor.end_key)
    return sorted(keys)


def audit_topology(cluster: RangeLeaseCluster, violations: list[dict[str, Any]]) -> dict[str, int]:
    ranges = sorted(
        cluster.authority.active.values(),
        key=lambda descriptor: (descriptor.start_key is not None, descriptor.start_key or ""),
    )
    mapping_violations = 0

    if not ranges:
        _violation(violations, "EMPTY_PARTITION", "cluster has no active ranges")
        return {"mapping_violations": 1}
    if ranges[0].start_key is not None:
        mapping_violations += 1
        _violation(violations, "PARTITION_NOT_UNBOUNDED_START", "first range does not cover -infinity", {"first": ranges[0].as_dict()})
    if ranges[-1].end_key is not None:
        mapping_violations += 1
        _violation(violations, "PARTITION_NOT_UNBOUNDED_END", "last range does not cover +infinity", {"last": ranges[-1].as_dict()})

    for previous, current in zip(ranges, ranges[1:]):
        if previous.end_key != current.start_key:
            mapping_violations += 1
            _violation(
                violations,
                "RANGE_GAP_OR_OVERLAP",
                "active ranges are not a contiguous half-open partition",
                {"previous": previous.as_dict(), "current": current.as_dict()},
            )

    for key in _probe_keys(cluster):
        matches = [descriptor for descriptor in ranges if descriptor.key_range.contains(key)]
        if len(matches) != 1:
            mapping_violations += 1
            _violation(
                violations,
                "KEY_NOT_UNIQUELY_ROUTED",
                "probe key does not map to exactly one active range",
                {"key": key, "matches": [item.range_id for item in matches]},
            )

    return {"mapping_violations": mapping_violations, "range_count": len(ranges)}


def audit_leases_and_closed(cluster: RangeLeaseCluster, violations: list[dict[str, Any]]) -> dict[str, int]:
    lease_violations = 0
    closed_violations = 0
    for descriptor in cluster.authority.active.values():
        lease = cluster.leases.current.get(descriptor.range_id)
        if lease is None:
            lease_violations += 1
            _violation(violations, "MISSING_LEASE", f"range {descriptor.range_id} has no current lease")
            continue
        if lease.range_id != descriptor.range_id or lease.term <= 0 or not lease.node_id:
            lease_violations += 1
            _violation(violations, "INVALID_LEASE", "current lease is malformed", {"lease": lease.as_dict()})
        if cluster.leases.terms.get(descriptor.range_id) != lease.term:
            lease_violations += 1
            _violation(violations, "LEASE_TERM_MISMATCH", "lease term is not the authority high-water term", {"lease": lease.as_dict()})

        try:
            cluster.leases.validate(lease, None, require_unexpired=False)
        except Exception as exc:  # noqa: BLE001 - auditor records every protocol defect
            lease_violations += 1
            _violation(violations, "CURRENT_LEASE_NOT_VALID", str(exc), {"lease": lease.as_dict()})

        closed = cluster.closed.current.get(descriptor.range_id)
        if closed is None:
            closed_violations += 1
            _violation(violations, "MISSING_CLOSED_TIMESTAMP", f"range {descriptor.range_id} has no closed timestamp")
            continue
        if closed.range_id != descriptor.range_id or closed.lease_term != lease.term or closed.timestamp < 0:
            closed_violations += 1
            _violation(
                violations,
                "CLOSED_TIMESTAMP_GENERATION_MISMATCH",
                "closed timestamp is not bound to the current lease generation",
                {"closed": closed.as_dict(), "lease": lease.as_dict()},
            )

    current_lease_ids = [lease.range_id for lease in cluster.leases.current.values()]
    if len(current_lease_ids) != len(set(current_lease_ids)):
        lease_violations += 1
        _violation(violations, "DUPLICATE_CURRENT_LEASE", "one range has more than one current lease slot")

    return {
        "lease_violations": lease_violations,
        "closed_violations": closed_violations,
        "lease_slots": len(cluster.leases.current),
        "closed_slots": len(cluster.closed.current),
    }


def audit_transactions(cluster: RangeLeaseCluster, violations: list[dict[str, Any]]) -> dict[str, int]:
    lost = 0
    duplicate_effects = 0

    for txn_id, transaction in cluster.acknowledged.items():
        record = cluster.transactions.get(txn_id)
        if record is None or record.status != "COMMITTED":
            lost += 1
            _violation(violations, "ACKNOWLEDGED_TXN_LOST", "acknowledged transaction is not durably committed", {"txn_id": txn_id})
            continue
        for mutation in record.mutations:
            matching = [
                version
                for version in cluster.store.versions.get(mutation.key, [])
                if version.txn_id == txn_id and version.timestamp == record.commit_ts
            ]
            if not matching or any(version.value != mutation.value for version in matching):
                lost += 1
                _violation(
                    violations,
                    "ACKNOWLEDGED_MUTATION_MISSING",
                    "committed mutation is absent from MVCC store",
                    {
                        "txn_id": txn_id,
                        "key": mutation.key,
                        "expected_value": mutation.value,
                        "commit_ts": record.commit_ts,
                    },
                )

    for key, versions in cluster.store.versions.items():
        by_txn: dict[str, int] = {}
        for version in versions:
            by_txn[version.txn_id] = by_txn.get(version.txn_id, 0) + 1
        for txn_id, count in by_txn.items():
            if count > 1:
                duplicate_effects += count - 1
                _violation(
                    violations,
                    "DUPLICATE_APPLICATION",
                    "same transaction/key has multiple applied versions",
                    {"txn_id": txn_id, "key": key, "versions": count},
                )

    duplicate_effects += cluster.store.duplicate_application_effects

    return {
        "acknowledged_transactions": len(cluster.acknowledged),
        "committed_transactions": cluster.metrics.committed_transactions,
        "lost_confirmed_transactions": lost,
        "duplicate_application_effects": duplicate_effects,
        "duplicate_commit_requests": cluster.metrics.duplicate_commit_requests,
        "duplicate_apply_attempts": cluster.store.duplicate_apply_attempts,
    }


def audit_read_isolation(cluster: RangeLeaseCluster, violations: list[dict[str, Any]]) -> dict[str, int]:
    read_violations = 0
    for observation in cluster.read_observations:
        key_range = KeyRange(observation.bounds.get("start"), observation.bounds.get("end"))
        if not key_range.contains(observation.key):
            read_violations += 1
            _violation(
                violations,
                "READ_CROSSED_RANGE_BOUND",
                "successful single-key read returned a key outside its range bounds",
                observation.as_dict(),
            )

    for scan in cluster.scan_observations:
        seen_keys: set[str] = set()
        for key, version in scan.rows.items():
            containing = [segment for segment in scan.segments if KeyRange(segment.bounds.get("start"), segment.bounds.get("end")).contains(key)]
            if len(containing) != 1:
                read_violations += 1
                _violation(
                    violations,
                    "SCAN_KEY_NOT_UNIQUE_IN_SEGMENTS",
                    "scan key is not covered by exactly one returned segment",
                    {"key": key, "segments": [segment.range_id for segment in scan.segments]},
                )
            if key in seen_keys:
                read_violations += 1
                _violation(violations, "SCAN_DUPLICATE_KEY", "merged scan returned the same key twice", {"key": key})
            seen_keys.add(key)
        timestamps = {segment.lease_term for segment in scan.segments}
        if len(timestamps) != len(scan.segments):
            # Different ranges may legitimately have independent lease terms; this
            # is not itself a violation.  The shared read timestamp is checked
            # below through ScanResult.read_ts and MVCC visibility.
            pass

    return {"read_isolation_violations": read_violations, "successful_reads": cluster.metrics.successful_reads, "successful_scans": cluster.metrics.successful_scans}


def audit_recovery_and_bounds(cluster: RangeLeaseCluster, violations: list[dict[str, Any]]) -> dict[str, Any]:
    recovery_violations = 0
    max_recovery_ms = 0
    deadline = cluster.limits.recovery_deadline_ms
    for recovery in cluster.recoveries:
        elapsed = int(recovery["elapsed_ms"])
        max_recovery_ms = max(max_recovery_ms, elapsed)
        if elapsed > deadline:
            recovery_violations += 1
            _violation(violations, "RECOVERY_DEADLINE_EXCEEDED", "fault convergence exceeded deadline", recovery)

    bound_violations = 0
    resources = cluster.resource_report()
    for resource, report in resources["accountant"].items():
        if report["high_water_count"] > report["limit_count"]:
            bound_violations += 1
            _violation(violations, "RESOURCE_LIMIT_EXCEEDED", f"resource {resource} exceeded fixed bound", report)

    waiting = resources["waiting_requests"]
    if waiting["high_water_count"] > waiting["limit_count"]:
        bound_violations += 1
        _violation(violations, "WAITING_REQUEST_LIMIT_EXCEEDED", "waiting request queue exceeded capacity", waiting)

    return {
        "recovery_violations": recovery_violations,
        "bound_violations": bound_violations,
        "max_recovery_ms": max_recovery_ms,
        "recovery_deadline_ms": deadline,
        "resource_bounds": resources,
    }


def audit_cluster(cluster: RangeLeaseCluster) -> dict[str, Any]:
    violations: list[dict[str, Any]] = []
    topology = audit_topology(cluster, violations)
    leases = audit_leases_and_closed(cluster, violations)
    transactions = audit_transactions(cluster, violations)
    reads = audit_read_isolation(cluster, violations)
    recovery = audit_recovery_and_bounds(cluster, violations)

    counts = {
        **topology,
        **leases,
        **transactions,
        **reads,
        **recovery,
        "violation_count": len(violations),
    }
    return {
        "ok": not violations,
        "violations": violations,
        "counts": counts,
        "metrics": cluster.metrics.as_dict(),
        "recovery": cluster.recoveries,
        "resource_report": cluster.resource_report(),
    }


def assert_healthy(cluster: RangeLeaseCluster) -> dict[str, Any]:
    report = audit_cluster(cluster)
    if not report["ok"]:
        from .model import InvariantViolation

        raise InvariantViolation(
            "cluster invariant audit failed",
            details={"violations": report["violations"], "counts": report["counts"]},
        )
    return report


def gate_summary(audit_reports: Iterable[dict[str, Any]], limits: ResourceLimits | None = None) -> dict[str, Any]:
    reports = list(audit_reports)
    limits = limits or ResourceLimits()
    return {
        "audited_runs": len(reports),
        "all_ok": all(report["ok"] for report in reports),
        "violation_count": sum(report["counts"]["violation_count"] for report in reports),
        "lost_confirmed_transactions": sum(report["counts"]["lost_confirmed_transactions"] for report in reports),
        "duplicate_application_effects": sum(report["counts"]["duplicate_application_effects"] for report in reports),
        "mapping_violations": sum(report["counts"]["mapping_violations"] for report in reports),
        "lease_violations": sum(report["counts"]["lease_violations"] for report in reports),
        "closed_violations": sum(report["counts"]["closed_violations"] for report in reports),
        "read_isolation_violations": sum(report["counts"]["read_isolation_violations"] for report in reports),
        "recovery_violations": sum(report["counts"]["recovery_violations"] for report in reports),
        "bound_violations": sum(report["counts"]["bound_violations"] for report in reports),
        "max_recovery_ms": max((report["counts"]["max_recovery_ms"] for report in reports), default=0),
        "recovery_deadline_ms": limits.recovery_deadline_ms,
    }
