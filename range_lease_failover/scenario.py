"""Deterministic end-to-end failure narrative and assertion collection."""

from __future__ import annotations

from typing import Any, Callable, Optional

from .cluster import RangeLeaseCluster
from .legacy import run_legacy_narrative
from .model import (
    FencedLeaseError,
    KEY_LAST,
    KEY_MID,
    KEY_ONE,
    KEY_SPLIT,
    Mutation,
    ResourceLimits,
    StaleRouteError,
    Transaction,
    TransactionAlreadyCommitted,
)
from .topology import RouteCache
from .verifier import audit_cluster


def expected_attempt(name: str, operation: Callable[[], Any], expected: tuple[type[BaseException], ...]) -> dict[str, Any]:
    try:
        result = operation()
    except expected as exc:
        return {
            "name": name,
            "rejected": True,
            "error": type(exc).__name__,
            "code": getattr(exc, "code", None),
            "message": str(exc),
            "details": getattr(exc, "details", {}),
        }
    except Exception as exc:  # pragma: no cover - defensive diagnostic
        raise AssertionError(f"{name}: expected {expected}, got {type(exc).__name__}: {exc}") from exc
    return {"name": name, "rejected": False, "result": getattr(result, "as_dict", lambda: result)()}


def run_narrative(seed: int = 82299, limits: Optional[ResourceLimits] = None) -> dict[str, Any]:
    cluster = RangeLeaseCluster(limits, seed=seed)
    attempts: list[dict[str, Any]] = []
    assertions: list[dict[str, Any]] = []

    def check(name: str, condition: bool, details: dict[str, Any] | None = None) -> None:
        assertions.append({"name": name, "passed": bool(condition), "details": details or {}})
        if not condition:
            raise AssertionError(f"narrative assertion failed: {name}: {details}")

    old_lease = cluster.current_lease(1)
    old_request = cluster.open_request(
        "commit",
        key=KEY_ONE,
        target_range_id=1,
        txn_id="txn-race",
        now_ms=100,
    )
    old_read = cluster.read_key(KEY_ONE, read_ts=100, lease=old_lease, now_ms=120)
    check("old_lease_can_read_before_failover", old_read.value is None and old_read.lease_term == 1)

    cluster.partition_node("node-a", 200)

    r2_lease = cluster.current_lease(2)
    r2_txn = Transaction("txn-unaffected-r2", 2, [Mutation(KEY_MID, "r2-ok")], created_at_ms=300)
    r2_commit = cluster.commit_transaction(
        r2_txn,
        lease=r2_lease,
        commit_ts=101,
        now_ms=300,
        acknowledge=True,
    )
    cluster.mark_unaffected_operation()
    r3_lease = cluster.current_lease(3)
    r3_txn = Transaction("txn-unaffected-r3", 3, [Mutation(KEY_LAST, "r3-ok")], created_at_ms=320)
    cluster.commit_transaction(r3_txn, lease=r3_lease, commit_ts=102, now_ms=340, acknowledge=True)
    cluster.mark_unaffected_operation()
    r3_read = cluster.read_key(KEY_LAST, read_ts=102, lease=r3_lease, now_ms=360)
    check("unaffected_ranges_keep_serving", r2_commit.duplicate is False and r3_read.value == "r3-ok")

    new_lease = cluster.transfer_lease(1, "node-b", 800, reason="partitioned-old-leaseholder")
    cluster.record_recovery(
        "lease-failover-race",
        started_at_ms=200,
        converged_at_ms=800,
        affected_ranges=[1],
        note="new term installed and old term fenced",
    )
    check("new_lease_has_higher_term", new_lease.term == old_lease.term + 1 and new_lease.node_id == "node-b")

    race_txn = Transaction(
        "txn-race",
        1,
        [Mutation(KEY_ONE, "committed-by-new")],
        created_at_ms=100,
    )
    race_commit = cluster.commit_transaction(
        race_txn,
        lease=new_lease,
        commit_ts=1_000,
        now_ms=850,
        acknowledge=True,
    )
    check("new_lease_commits_acknowledged_txn", race_commit.applied_mutations == 1 and race_commit.acknowledged)

    closed_state = cluster.advance_closed_timestamp(1, new_lease, 1_000, 950)
    check("closed_timestamp_advances_with_new_generation", closed_state.timestamp == 1_000 and closed_state.lease_term == 2)

    stale_race_txn = Transaction(
        "txn-race",
        1,
        [Mutation(KEY_ONE, "old-stale-timestamp")],
        created_at_ms=100,
    )
    attempts.append(
        expected_attempt(
            "old_lease_commits_same_txn_with_old_timestamp",
            lambda: cluster.commit_transaction(
                stale_race_txn,
                lease=old_lease,
                commit_ts=900,
                now_ms=1_000,
            ),
            (FencedLeaseError,),
        )
    )
    attempts.append(
        expected_attempt(
            "old_lease_advances_closed_timestamp",
            lambda: cluster.advance_closed_timestamp(1, old_lease, 999, 1_050),
            (FencedLeaseError,),
        )
    )
    attempts.append(
        expected_attempt(
            "old_lease_rolls_back_committed_txn_with_token",
            lambda: cluster.rollback_transaction("txn-race", lease=old_lease, now_ms=1_100),
            (FencedLeaseError,),
        )
    )
    attempts.append(
        expected_attempt(
            "committed_txn_cannot_rollback_without_stale_token",
            lambda: cluster.rollback_transaction("txn-race", now_ms=1_110),
            (TransactionAlreadyCommitted,),
        )
    )
    cluster.close_request(old_request.request_id, "REJECTED", now_ms=1_120)

    stale_cache = RouteCache(cluster.authority)
    split_result = cluster.split_range(1, KEY_SPLIT, 1_200)
    left_id = split_result.outcome.left.range_id
    right_id = split_result.outcome.right.range_id
    check(
        "split_creates_two_unique_half_open_ranges",
        split_result.outcome.left.start_key is None
        and split_result.outcome.left.end_key == KEY_SPLIT
        and split_result.outcome.right.start_key == KEY_SPLIT
        and split_result.outcome.right.end_key == "key-004000",
    )
    check("split_inherits_closed_timestamp", split_result.inherited_closed_ts == 1_000)

    cluster.advance_closed_timestamp(left_id, split_result.child_leases[left_id], 1_100, 1_300)
    cluster.advance_closed_timestamp(right_id, split_result.child_leases[right_id], 1_100, 1_350)

    attempts.append(
        expected_attempt(
            "stale_cache_routes_key_to_retired_parent",
            lambda: cluster.read_key(KEY_ONE, read_ts=1_000, cache=stale_cache, now_ms=1_400),
            (StaleRouteError,),
        )
    )
    stale_cache.refresh()
    refreshed_read = cluster.read_key(KEY_ONE, read_ts=1_000, cache=stale_cache, now_ms=1_410)
    check("refreshed_route_reads_committed_value", refreshed_read.value == "committed-by-new" and refreshed_read.range_id == left_id)

    pre_write_scan = cluster.scan_range(None, "key-004000", read_ts=1_100, now_ms=1_500)
    check(
        "split_scan_uses_two_segments_and_same_timestamp",
        [segment.range_id for segment in pre_write_scan.segments] == [left_id, right_id]
        and pre_write_scan.read_ts == 1_100
        and pre_write_scan.values().get(KEY_ONE) == "committed-by-new",
        {"segments": [segment.as_dict() for segment in pre_write_scan.segments]},
    )

    left_txn = Transaction("txn-left-child", left_id, [Mutation("key-001500", "left-value")], created_at_ms=1_550)
    cluster.commit_transaction(left_txn, lease=split_result.child_leases[left_id], commit_ts=1_200, now_ms=1_600, acknowledge=True)
    right_txn = Transaction("txn-right-child", right_id, [Mutation("key-002500", "right-value")], created_at_ms=1_620)
    cluster.commit_transaction(right_txn, lease=split_result.child_leases[right_id], commit_ts=1_201, now_ms=1_650, acknowledge=True)
    r2_second = Transaction("txn-unaffected-r2-second", 2, [Mutation("key-006000", "r2-second")], created_at_ms=1_680)
    cluster.commit_transaction(r2_second, lease=r2_lease, commit_ts=1_202, now_ms=1_700, acknowledge=True)
    cluster.mark_unaffected_operation()

    cluster.queue_lease_heartbeat(old_lease, sent_at_ms=200, kind="heartbeat")
    cluster.queue_lease_heartbeat(old_lease, sent_at_ms=210, kind="renewal")
    heal_rejections = cluster.heal_node("node-a", 2_000)
    cluster.record_recovery(
        "network-heal-stale-lease",
        started_at_ms=200,
        converged_at_ms=2_000,
        affected_ranges=[1],
        note="delayed old generation messages rejected after healing",
    )
    check("healed_network_rejects_both_stale_messages", len(heal_rejections) == 2 and all(not item["ok"] for item in heal_rejections))

    attempts.append(
        expected_attempt(
            "direct_old_lease_renewal_after_heal",
            lambda: cluster.renew_lease(old_lease, 2_050),
            (FencedLeaseError,),
        )
    )

    final_scan = cluster.scan_range(None, None, read_ts=1_202, now_ms=2_100)
    expected_values = {
        KEY_ONE: "committed-by-new",
        "key-001500": "left-value",
        "key-002500": "right-value",
        KEY_MID: "r2-ok",
        "key-006000": "r2-second",
        KEY_LAST: "r3-ok",
    }
    check("final_scan_is_consistent_across_all_ranges", final_scan.values() == expected_values, final_scan.as_dict())

    boundary_left = cluster.client_read_with_refresh(KEY_SPLIT, read_ts=1_202, now_ms=2_150)
    boundary_before = cluster.client_read_with_refresh("key-001999", read_ts=1_202, now_ms=2_160)
    boundary_after = cluster.client_read_with_refresh("key-003999", read_ts=1_202, now_ms=2_170)
    check(
        "split_boundary_belongs_to_right_half_open_range",
        boundary_left.range_id == right_id
        and boundary_before.range_id == left_id
        and boundary_after.range_id == right_id,
        {"boundary": boundary_left.as_dict(), "before": boundary_before.as_dict(), "after": boundary_after.as_dict()},
    )

    audit = audit_cluster(cluster)
    check("final_invariant_audit_passes", audit["ok"], audit["violations"])
    legacy = run_legacy_narrative()
    check("legacy_baseline_reproduces_failure", legacy["violation_count"] > 0, legacy["metrics"])

    rejected_attempts = [attempt for attempt in attempts if attempt["rejected"]]
    check("all_dangerous_interleavings_are_rejected", len(rejected_attempts) == len(attempts) and len(attempts) >= 5)

    return {
        "schema": "range-lease-failover-narrative/v1",
        "seed": seed,
        "passed": True,
        "assertions": assertions,
        "attempts": attempts,
        "audit": audit,
        "legacy_comparison": legacy,
        "recovery": cluster.recoveries,
        "metrics": cluster.metrics.as_dict(),
        "resource_report": cluster.resource_report(),
        "final_values": final_scan.values(),
    }
