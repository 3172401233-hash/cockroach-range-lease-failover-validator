"""Naive baseline that reproduces the failure chain in the task statement.

This is deliberately not the safe cluster.  It models the bugs that the
reference validator must prevent: lease tokens are not fenced by monotonic
terms, stale route caches keep using a retired parent, transaction commits are
not idempotent, and a resurrected old lease can roll back an acknowledged
transaction.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import KeyRange, KEY_SPLIT, KEY_ONE


@dataclass
class LegacyLease:
    range_id: int
    node_id: str
    term: int
    expires_at_ms: int


@dataclass
class LegacyRecord:
    txn_id: str
    status: str
    commit_ts: int
    acknowledged: bool = False


class LegacyFailureCluster:
    def __init__(self) -> None:
        self.leases: dict[int, LegacyLease] = {
            1: LegacyLease(1, "node-a", term=1, expires_at_ms=10_000),
        }
        self.previous_lease: Optional[LegacyLease] = None
        self.route_version = 1
        self.split_at = KEY_SPLIT
        self.data: dict[str, dict[str, Any]] = {}
        self.transactions: dict[str, LegacyRecord] = {}
        self.dual_lease_generations = 0
        self.stale_routes_accepted = 0
        self.duplicate_applications = 0
        self.cross_split_mixed_reads = 0
        self.acknowledged_rollbacks = 0
        self.resurrected_old_leases = 0
        self.timeline: list[dict[str, Any]] = []

    def _record(self, at_ms: int, kind: str, **details: Any) -> None:
        self.timeline.append({"at_ms": at_ms, "kind": kind, "details": details})

    def transfer_lease(self, now_ms: int, new_node: str = "node-b") -> LegacyLease:
        self.previous_lease = self.leases[1]
        new_lease = LegacyLease(1, new_node, term=2, expires_at_ms=now_ms + 10_000)
        self.leases[1] = new_lease
        self._record(now_ms, "lease.transfer", old_term=1, new_term=2, new_node=new_node)
        return new_lease

    def commit(
        self,
        txn_id: str,
        key: str,
        value: Any,
        commit_ts: int,
        lease: LegacyLease,
        now_ms: int = 0,
    ) -> None:
        # The naive plane trusts the presented lease and has no transaction
        # identity gate at the storage boundary.
        existing = self.transactions.get(txn_id)
        if existing is not None and existing.status == "COMMITTED":
            self.duplicate_applications += 1
            self._record(now_ms, "transaction.duplicate_apply", txn_id=txn_id, key=key, term=lease.term)
            existing.commit_ts = commit_ts
            existing.status = "COMMITTED"
        self.data[key] = {"value": value, "timestamp": commit_ts, "txn_id": txn_id, "term": lease.term}
        if existing is None:
            self.transactions[txn_id] = LegacyRecord(txn_id=txn_id, status="COMMITTED", commit_ts=commit_ts)
        self._record(now_ms, "transaction.commit", txn_id=txn_id, key=key, commit_ts=commit_ts, term=lease.term)

    def acknowledge(self, txn_id: str, now_ms: int) -> None:
        record = self.transactions[txn_id]
        record.acknowledged = True
        self._record(now_ms, "transaction.acknowledged", txn_id=txn_id)

    def split(self, now_ms: int) -> None:
        self.route_version += 1
        self._record(now_ms, "range.split", split_key=self.split_at, route_version=self.route_version)

    def stale_parent_scan(self, now_ms: int, read_ts: int) -> dict[str, Any]:
        # A stale client still addresses retired parent range 1.  The naive
        # server does not revalidate the metadata generation or bound the scan.
        parent = KeyRange(None, "key-004000")
        rows = {key: item for key, item in self.data.items() if parent.contains(key) and item["timestamp"] <= read_ts}
        left_side = any(key < self.split_at for key in rows)
        right_side = any(key >= self.split_at and key < "key-004000" for key in rows)
        self.stale_routes_accepted += 1
        if left_side and right_side:
            self.cross_split_mixed_reads += 1
        self._record(now_ms, "read.cross_split_mixed", keys=sorted(rows), mixed=left_side and right_side)
        return rows

    def heal_and_resurrect_old_lease(self, now_ms: int) -> LegacyLease:
        assert self.previous_lease is not None
        # Network recovery delivers a delayed renewal.  Expiration-only checks
        # accept the old term and make the old lease appear effective again.
        old = self.previous_lease
        if now_ms <= old.expires_at_ms:
            self.resurrected_old_leases += 1
            self.dual_lease_generations += 1
            self.leases[1] = old
        self._record(now_ms, "network.healed_old_lease_resurrected", old_term=old.term, current_term=2)
        return old

    def rollback_confirmed(self, txn_id: str, now_ms: int) -> None:
        record = self.transactions[txn_id]
        if record.acknowledged and record.status == "COMMITTED":
            record.status = "ROLLED_BACK"
            self.acknowledged_rollbacks += 1
            self._record(now_ms, "transaction.acknowledged_rollback", txn_id=txn_id)


def run_legacy_narrative() -> dict[str, Any]:
    legacy = LegacyFailureCluster()
    new_lease = legacy.transfer_lease(800)

    legacy.commit("txn-race", KEY_ONE, "committed-by-new", commit_ts=1_000, lease=new_lease, now_ms=900)
    legacy.acknowledge("txn-race", 950)
    legacy.commit("txn-race", KEY_ONE, "old-stale-timestamp", commit_ts=900, lease=legacy.previous_lease, now_ms=1_000)

    legacy.split(1_200)
    legacy.commit("txn-left", "key-001500", "left-value", commit_ts=1_100, lease=new_lease, now_ms=1_300)
    legacy.commit("txn-right", "key-002500", "right-value", commit_ts=1_101, lease=new_lease, now_ms=1_350)
    mixed = legacy.stale_parent_scan(1_500, read_ts=1_101)

    legacy.heal_and_resurrect_old_lease(2_000)
    legacy.rollback_confirmed("txn-race", 2_050)

    findings = [
        {"code": "DUAL_ACTIVE_LEASE_GENERATIONS", "count": legacy.dual_lease_generations, "message": "network recovery resurrected old lease term 1 beside term 2"},
        {"code": "DUPLICATE_TRANSACTION_APPLICATION", "count": legacy.duplicate_applications, "message": "same acknowledged transaction was applied again by old leaseholder"},
        {"code": "ACKNOWLEDGED_TRANSACTION_ROLLED_BACK", "count": legacy.acknowledged_rollbacks, "message": "client observed commit then rollback after old lease recovery"},
        {"code": "CROSS_SPLIT_MIXED_READ", "count": legacy.cross_split_mixed_reads, "message": "stale parent route returned keys from both split children"},
        {"code": "STALE_ROUTE_ACCEPTED", "count": legacy.stale_routes_accepted, "message": "superseded split metadata was accepted without refresh/fence"},
        {"code": "MIXED_READ_KEYS", "count": len(mixed), "message": "keys returned by unsafe parent scan", "keys": sorted(mixed)},
    ]
    violation_count = sum(int(item["count"]) for item in findings if item["code"] != "MIXED_READ_KEYS")
    return {
        "schema": "range-lease-legacy-baseline/v1",
        "ok": False,
        "violation_count": violation_count,
        "findings": findings,
        "timeline": legacy.timeline,
        "metrics": {
            "dual_lease_generations": legacy.dual_lease_generations,
            "duplicate_applications": legacy.duplicate_applications,
            "cross_split_mixed_reads": legacy.cross_split_mixed_reads,
            "acknowledged_rollbacks": legacy.acknowledged_rollbacks,
            "stale_routes_accepted": legacy.stale_routes_accepted,
            "resurrected_old_leases": legacy.resurrected_old_leases,
        },
    }
