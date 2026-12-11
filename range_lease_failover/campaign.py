"""Deterministic randomized interleaving campaign for the safe cluster."""

from __future__ import annotations

import random
from typing import Any, Optional

from .cluster import RangeLeaseCluster
from .model import (
    FencedLeaseError,
    Mutation,
    ResourceLimits,
    StaleRouteError,
    Transaction,
)
from .topology import RouteCache
from .verifier import audit_cluster


KEY_POOL = [f"key-{index:06d}" for index in range(0, 10_000, 250)]


def _keys_in_range(cluster: RangeLeaseCluster, range_id: int) -> list[str]:
    descriptor = cluster.authority.active[range_id]
    return [key for key in KEY_POOL if descriptor.key_range.contains(key)]


def _adjacent_pairs(cluster: RangeLeaseCluster) -> list[tuple[int, int]]:
    ranges = sorted(
        cluster.authority.active.values(),
        key=lambda item: (item.start_key is not None, item.start_key or ""),
    )
    pairs: list[tuple[int, int]] = []
    for left, right in zip(ranges, ranges[1:]):
        if left.end_key == right.start_key:
            pairs.append((left.range_id, right.range_id))
    return pairs


def run_chaos(seed: int, steps: int = 80, limits: Optional[ResourceLimits] = None) -> dict[str, Any]:
    rng = random.Random(seed)
    cluster = RangeLeaseCluster(limits, seed=seed)
    now_ms = 0
    txn_serial = 0
    stale_caches: list[RouteCache] = []
    old_leases: list[Any] = []
    committed_ranges: list[tuple[str, int, str, Any]] = []
    action_log: list[dict[str, Any]] = []
    rejection_counts = {"fenced": 0, "stale_route": 0}

    action_weights = [
        ("read", 18),
        ("write", 20),
        ("transfer", 12),
        ("closed", 10),
        ("split", 8),
        ("merge", 6),
        ("stale_route", 10),
        ("stale_lease", 12),
        ("duplicate_commit", 8),
        ("network_race", 6),
    ]
    actions = [name for name, weight in action_weights for _ in range(weight)]

    for step in range(steps):
        now_ms += rng.randint(1, 25)
        action = rng.choice(actions)
        detail: dict[str, Any] = {"step": step, "at_ms": now_ms, "action": action}

        if action == "read":
            key = rng.choice(KEY_POOL)
            result = cluster.read_key(key, now_ms=now_ms)
            detail.update(key=key, range_id=result.range_id, value=result.value)

        elif action == "write":
            descriptor = rng.choice(list(cluster.authority.active.values()))
            keys = _keys_in_range(cluster, descriptor.range_id)
            if not keys:
                action = "read"
                key = rng.choice(KEY_POOL)
                result = cluster.read_key(key, now_ms=now_ms)
                detail.update(key=key, range_id=result.range_id, value=result.value, fallback=True)
            else:
                key = rng.choice(keys)
                txn_serial += 1
                txn_id = f"chaos-{seed}-{step}-{txn_serial}"
                transaction = Transaction(
                    txn_id=txn_id,
                    range_id=descriptor.range_id,
                    mutations=[Mutation(key, f"value-{seed}-{step}")],
                    created_at_ms=now_ms,
                )
                result = cluster.commit_transaction(
                    transaction,
                    lease=cluster.current_lease(descriptor.range_id),
                    now_ms=now_ms,
                    acknowledge=rng.random() < 0.8,
                )
                committed_ranges.append((txn_id, descriptor.range_id, key, transaction.mutations[0].value))
                detail.update(txn_id=txn_id, key=key, commit_ts=result.commit_ts, acknowledged=result.acknowledged)

        elif action == "transfer":
            descriptor = rng.choice(list(cluster.authority.active.values()))
            old_lease = cluster.current_lease(descriptor.range_id)
            node_id = rng.choice(cluster.node_ids)
            new_lease = cluster.transfer_lease(descriptor.range_id, node_id, now_ms, reason="chaos-transfer")
            old_leases.append(old_lease)
            elapsed = rng.randint(100, 2_400)
            started = max(0, now_ms - elapsed)
            cluster.record_recovery(
                f"chaos-transfer-{seed}-{step}",
                started_at_ms=started,
                converged_at_ms=now_ms,
                affected_ranges=[descriptor.range_id],
                note="deterministic transfer convergence",
            )
            detail.update(range_id=descriptor.range_id, old_term=old_lease.term, new_term=new_lease.term, node_id=node_id)

        elif action == "closed":
            descriptor = rng.choice(list(cluster.authority.active.values()))
            lease = cluster.current_lease(descriptor.range_id)
            timestamp = cluster.timestamps.next()
            state = cluster.advance_closed_timestamp(descriptor.range_id, lease, timestamp, now_ms)
            detail.update(range_id=descriptor.range_id, closed_ts=state.timestamp, term=state.lease_term)

        elif action == "split":
            if len(cluster.authority.active) >= 12:
                detail["skipped"] = "range campaign cap"
            else:
                descriptor = rng.choice(list(cluster.authority.active.values()))
                candidates = [
                    key
                    for key in KEY_POOL
                    if descriptor.key_range.contains(key) and key != descriptor.start_key and key != descriptor.end_key
                ]
                if not candidates:
                    detail["skipped"] = "no split candidate"
                else:
                    split_key = rng.choice(candidates)
                    stale_caches.append(RouteCache(cluster.authority))
                    outcome = cluster.split_range(descriptor.range_id, split_key, now_ms)
                    detail.update(
                        parent=descriptor.range_id,
                        split_key=split_key,
                        left=outcome.outcome.left.range_id,
                        right=outcome.outcome.right.range_id,
                        metadata_version=outcome.outcome.metadata_version,
                    )

        elif action == "merge":
            pairs = _adjacent_pairs(cluster)
            if not pairs or len(cluster.authority.active) <= 3:
                detail["skipped"] = "no adjacent merge pair"
            else:
                left_id, right_id = rng.choice(pairs)
                old_leases.append(cluster.current_lease(left_id))
                old_leases.append(cluster.current_lease(right_id))
                outcome = cluster.merge_ranges(left_id, right_id, now_ms)
                detail.update(left=left_id, right=right_id, merged=outcome.outcome.merged.range_id)

        elif action == "stale_route":
            stale = [cache for cache in stale_caches if cache.is_stale]
            if not stale:
                key = rng.choice(KEY_POOL)
                result = cluster.read_key(key, now_ms=now_ms)
                detail.update(key=key, range_id=result.range_id, fallback="fresh-read")
            else:
                cache = rng.choice(stale)
                key = rng.choice(KEY_POOL)
                try:
                    cluster.read_key(key, cache=cache, read_ts=cluster.timestamps.value, now_ms=now_ms)
                except StaleRouteError:
                    rejection_counts["stale_route"] += 1
                    detail.update(key=key, rejected="STALE_ROUTE", cache_version=cache.metadata_version)
                else:
                    detail["unexpected_stale_read"] = True
                cache.refresh()

        elif action == "stale_lease":
            if not old_leases:
                descriptor = rng.choice(list(cluster.authority.active.values()))
                old_leases.append(cluster.current_lease(descriptor.range_id))
                detail["fallback"] = "captured current lease"
            else:
                old_lease = rng.choice(old_leases)
                if rng.random() < 0.5:
                    try:
                        cluster.renew_lease(old_lease, now_ms)
                    except FencedLeaseError:
                        rejection_counts["fenced"] += 1
                        detail.update(rejected="FENCED_LEASE", range_id=old_lease.range_id, term=old_lease.term, kind="renew")
                else:
                    txn_id = f"chaos-stale-{seed}-{step}"
                    try:
                        key_pool = _keys_in_range(cluster, old_lease.range_id)
                    except KeyError:
                        key_pool = []
                    key = rng.choice(key_pool) if key_pool else rng.choice(KEY_POOL)
                    transaction = Transaction(
                        txn_id=txn_id,
                        range_id=old_lease.range_id,
                        mutations=[Mutation(key, "stale")],
                        created_at_ms=now_ms,
                    )
                    try:
                        cluster.commit_transaction(transaction, lease=old_lease, commit_ts=cluster.timestamps.next(), now_ms=now_ms)
                    except FencedLeaseError:
                        rejection_counts["fenced"] += 1
                        detail.update(rejected="FENCED_LEASE", range_id=old_lease.range_id, term=old_lease.term, kind="commit", key=key)

        elif action == "duplicate_commit":
            active_records = [item for item in committed_ranges if cluster.authority.active.get(item[1]) is not None]
            if not active_records:
                detail["skipped"] = "no active committed record"
            else:
                txn_id, range_id, key, value = rng.choice(active_records)
                duplicate = Transaction(txn_id, range_id, [Mutation(key, value)], created_at_ms=now_ms)
                result = cluster.commit_transaction(
                    duplicate,
                    lease=cluster.current_lease(range_id),
                    now_ms=now_ms,
                )
                detail.update(txn_id=txn_id, duplicate=result.duplicate, applied=result.applied_mutations)
                if not result.duplicate:
                    raise AssertionError("retry of committed transaction was not idempotent")

        elif action == "network_race":
            node_id = rng.choice(cluster.node_ids)
            cluster.partition_node(node_id, now_ms)
            if old_leases:
                cluster.queue_lease_heartbeat(rng.choice(old_leases), sent_at_ms=max(0, now_ms - 100), kind="heartbeat")
            rejections = cluster.heal_node(node_id, now_ms)
            rejection_counts["fenced"] += sum(1 for item in rejections if not item["ok"])
            detail.update(node_id=node_id, stale_messages=len(rejections), rejected=sum(1 for item in rejections if not item["ok"]))

        action_log.append(detail)

    audit = audit_cluster(cluster)
    if not audit["ok"]:
        raise AssertionError(f"chaos seed {seed} audit failed: {audit['violations']}")

    boundary_probes = []
    for key in KEY_POOL[::4]:
        result = cluster.client_read_with_refresh(key, read_ts=cluster.timestamps.value, now_ms=now_ms + 1)
        boundary_probes.append({"key": key, "range_id": result.range_id, "ok": True})

    return {
        "schema": "range-lease-chaos-campaign/v1",
        "seed": seed,
        "steps": steps,
        "action_count": len(action_log),
        "rejection_counts": rejection_counts,
        "action_log_tail": action_log[-20:],
        "audit": audit,
        "boundary_probe_count": len(boundary_probes),
        "final_ranges": [descriptor.as_dict() for descriptor in cluster.authority.active.values()],
        "metrics": cluster.metrics.as_dict(),
        "resource_report": cluster.resource_report(),
    }
