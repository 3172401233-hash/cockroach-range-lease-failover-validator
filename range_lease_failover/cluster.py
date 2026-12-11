"""Deterministic in-process Cockroach-like range lease failover cluster."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .bounded import RequestLedger, ResourceAccountant
from .leases import ClosedTimestampManager, LeaseAuthority
from .model import (
    ClientRequest,
    Event,
    EventLog,
    FencedLeaseError,
    KeyRange,
    Lease,
    RangeLeaseError,
    ResourceLimits,
    StaleRouteError,
    TimestampClock,
    Transaction,
    TransactionAlreadyCommitted,
)
from .storage import MVCCStore, TransactionRegistry, Version
from .topology import MergeOutcome, MetadataAuthority, RouteCache, SplitOutcome


@dataclass
class ClusterMetrics:
    committed_transactions: int = 0
    acknowledged_transactions: int = 0
    duplicate_commit_requests: int = 0
    fenced_commit_rejections: int = 0
    fenced_renew_rejections: int = 0
    fenced_heartbeat_rejections: int = 0
    stale_route_rejections: int = 0
    route_refreshes: int = 0
    successful_reads: int = 0
    successful_scans: int = 0
    lease_transfers: int = 0
    closed_advances: int = 0
    splits: int = 0
    merges: int = 0
    recovery_records: int = 0
    unaffected_successful_operations: int = 0

    def as_dict(self) -> dict[str, int]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class ReadResult:
    key: str
    value: Any
    read_ts: int
    range_id: int
    metadata_version: int
    lease_term: int
    node_id: str
    bounds: dict[str, Optional[str]]
    cache_version: Optional[int]

    def as_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "value": self.value,
            "read_ts": self.read_ts,
            "range_id": self.range_id,
            "metadata_version": self.metadata_version,
            "lease_term": self.lease_term,
            "node_id": self.node_id,
            "bounds": self.bounds,
            "cache_version": self.cache_version,
        }


@dataclass(frozen=True)
class ScanSegment:
    range_id: int
    bounds: dict[str, Optional[str]]
    metadata_version: int
    lease_term: int
    node_id: str
    row_count: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "range_id": self.range_id,
            "bounds": self.bounds,
            "metadata_version": self.metadata_version,
            "lease_term": self.lease_term,
            "node_id": self.node_id,
            "row_count": self.row_count,
        }


@dataclass(frozen=True)
class ScanResult:
    rows: dict[str, Version]
    segments: tuple[ScanSegment, ...]
    read_ts: int
    start: Optional[str]
    end: Optional[str]

    def values(self) -> dict[str, Any]:
        return {key: version.value for key, version in self.rows.items()}

    def as_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "read_ts": self.read_ts,
            "values": self.values(),
            "segments": [segment.as_dict() for segment in self.segments],
        }


@dataclass(frozen=True)
class CommitResult:
    transaction: Transaction
    duplicate: bool
    applied_mutations: int
    commit_ts: int
    acknowledged: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.transaction.txn_id,
            "duplicate": self.duplicate,
            "applied_mutations": self.applied_mutations,
            "commit_ts": self.commit_ts,
            "acknowledged": self.acknowledged,
            "status": self.transaction.status,
        }


@dataclass(frozen=True)
class SplitResult:
    outcome: SplitOutcome
    child_leases: dict[int, Lease]
    inherited_closed_ts: Optional[int]


@dataclass(frozen=True)
class MergeResult:
    outcome: MergeOutcome
    merged_lease: Lease
    merged_closed_ts: int


class RangeLeaseCluster:
    """Safe reference cluster with explicit generation fences and bounded state."""

    def __init__(
        self,
        limits: Optional[ResourceLimits] = None,
        *,
        seed: int = 0,
        node_ids: tuple[str, ...] = ("node-a", "node-b", "node-c"),
        now_ms: int = 0,
    ):
        self.limits = limits or ResourceLimits()
        self.seed = seed
        self.node_ids = node_ids
        self.now_ms = now_ms

        self.authority = MetadataAuthority(self.limits)
        self.leases = LeaseAuthority(self.limits)
        self.closed = ClosedTimestampManager(self.limits)
        self.store = MVCCStore()
        self.transactions = TransactionRegistry(self.limits.max_transactions)
        self.requests = RequestLedger(self.limits.max_waiting_requests)
        self.events = EventLog(self.limits.max_events)
        self.accountant = ResourceAccountant(self.limits)
        self.timestamps = TimestampClock(100)

        self.metrics = ClusterMetrics()
        self.acknowledged: dict[str, Transaction] = {}
        self.read_observations: list[ReadResult] = []
        self.scan_observations: list[ScanResult] = []
        self.recoveries: list[dict[str, Any]] = []
        self.network_partitions: set[str] = set()
        self.heartbeat_queue: list[dict[str, Any]] = []
        self.renewal_rejections: list[dict[str, Any]] = []
        self.heartbeat_rejections: list[dict[str, Any]] = []

        self._event_seq = 0
        self._request_seq = 0
        self.bootstrap()
        self.observe_resources()

    def bootstrap(self) -> None:
        initial = (
            (None, "key-004000", "node-a"),
            ("key-004000", "key-008000", "node-c"),
            ("key-008000", None, "node-b"),
        )
        for range_id, (start, end, node_id) in enumerate(initial, start=1):
            descriptor = self.authority.add_initial(range_id, KeyRange(start, end), self.now_ms)
            lease = self.leases.install(range_id, node_id, self.now_ms)
            self.closed.initialize(range_id, lease, timestamp=100, now_ms=self.now_ms)
            self.emit(
                "range.bootstrap",
                f"range {range_id} leased by {node_id}",
                self.now_ms,
                range_id=range_id,
                descriptor=descriptor.as_dict(),
                lease=lease.as_dict(),
                closed_timestamp=100,
            )
        self.authority.assert_partition_integrity()

    def time_now(self, now_ms: Optional[int]) -> int:
        if now_ms is None:
            return self.now_ms
        if now_ms < self.now_ms:
            raise ValueError(f"logical clock cannot move backwards: {now_ms} < {self.now_ms}")
        self.now_ms = now_ms
        return now_ms

    def emit(self, kind: str, message: str, now_ms: Optional[int] = None, **details: Any) -> Event:
        timestamp = self.time_now(now_ms)
        self._event_seq += 1
        event = Event(seq=self._event_seq, at_ms=timestamp, kind=kind, message=message, details=details)
        self.events.add(event)
        self.observe_resources()
        return event

    def observe_resources(self) -> None:
        self.accountant.observe("ranges", len(self.authority.active))
        self.accountant.observe("lease_slots", len(self.leases.current))
        self.accountant.observe(
            "lease_generation_history_per_range",
            self.leases.high_water_history(),
        )
        self.accountant.observe("closed_slots", len(self.closed.current))
        self.accountant.observe(
            "closed_timestamp_history_per_range",
            self.closed.high_water_history(),
        )
        self.accountant.observe(
            "metadata_records",
            len(self.authority.active) + len(self.authority.history),
        )
        self.accountant.observe("waiting_requests", len(self.requests))
        self.accountant.observe("transactions", len(self.transactions.records))
        self.accountant.observe("events", len(self.events.events))

    def open_request(
        self,
        kind: str,
        *,
        key: Optional[str] = None,
        target_range_id: Optional[int] = None,
        txn_id: Optional[str] = None,
        now_ms: Optional[int] = None,
    ) -> ClientRequest:
        timestamp = self.time_now(now_ms)
        self._request_seq += 1
        request = ClientRequest(
            request_id=f"req-{self._request_seq:06d}",
            kind=kind,
            opened_at_ms=timestamp,
            target_range_id=target_range_id,
            key=key,
            txn_id=txn_id,
        )
        self.requests.open(request)
        self.emit("request.opened", f"{kind} request {request.request_id} opened", timestamp, request=request.as_dict())
        return request

    def close_request(self, request_id: str, status: str = "COMPLETED", *, now_ms: Optional[int] = None) -> Optional[ClientRequest]:
        timestamp = self.time_now(now_ms)
        request = self.requests.close(request_id, status)
        if request is not None:
            self.emit("request.closed", f"request {request_id} closed as {status}", timestamp, request=request.as_dict())
        return request

    def current_lease(self, range_id: int) -> Lease:
        lease = self.leases.get(range_id)
        if lease is None:
            raise RangeLeaseError("range has no current lease", details={"range_id": range_id})
        return lease

    def read_key(
        self,
        key: str,
        *,
        read_ts: Optional[int] = None,
        lease: Optional[Lease] = None,
        cache: Optional[RouteCache] = None,
        node_id: Optional[str] = None,
        target_range_id: Optional[int] = None,
        expected_metadata_version: Optional[int] = None,
        now_ms: Optional[int] = None,
    ) -> ReadResult:
        timestamp = self.time_now(now_ms)
        cache_version = cache.metadata_version if cache is not None else None

        if cache is not None and cache.is_stale:
            current = self.authority.route(key)
            self.metrics.stale_route_rejections += 1
            self.emit(
                "route.stale_rejected",
                f"stale route cache v{cache.metadata_version} rejected for {key}",
                timestamp,
                key=key,
                cache_version=cache.metadata_version,
                authority_version=self.authority.version,
                current_range_id=current.range_id,
            )
            raise StaleRouteError(
                "client route cache is older than authoritative metadata",
                details={
                    "key": key,
                    "cache_version": cache.metadata_version,
                    "authority_version": self.authority.version,
                    "current_range_id": current.range_id,
                },
            )

        if target_range_id is not None:
            descriptor = self.authority.validate_target(
                target_range_id,
                key,
                expected_metadata_version if expected_metadata_version is not None else self.authority.version,
            )
        elif cache is not None:
            descriptor = cache.route(key)
        else:
            descriptor = self.authority.route(key)

        if lease is None:
            lease = self.current_lease(descriptor.range_id)
        else:
            lease = self.leases.validate(lease, timestamp)
            if lease.range_id != descriptor.range_id:
                raise RangeLeaseError(
                    "lease token does not match routed range",
                    code="NOT_LEASEHOLDER",
                    details={"lease": lease.as_dict(), "routed_range_id": descriptor.range_id},
                )
        if node_id is not None and node_id != lease.node_id:
            from .model import NotLeaseholderError

            raise NotLeaseholderError(
                "request sent to non-leaseholder node",
                details={"requested_node": node_id, "lease_node": lease.node_id},
            )

        effective_read_ts = self.timestamps.value if read_ts is None else read_ts
        version = self.store.read(key, effective_read_ts)
        result = ReadResult(
            key=key,
            value=version.value if version is not None else None,
            read_ts=effective_read_ts,
            range_id=descriptor.range_id,
            metadata_version=descriptor.version,
            lease_term=lease.term,
            node_id=lease.node_id,
            bounds=descriptor.key_range.as_dict(),
            cache_version=cache_version,
        )
        self.read_observations.append(result)
        self.metrics.successful_reads += 1
        self.emit("read.completed", f"read {key} at ts={effective_read_ts} from range {descriptor.range_id}", timestamp, result=result.as_dict())
        return result

    def client_read_with_refresh(
        self,
        key: str,
        *,
        cache: Optional[RouteCache] = None,
        read_ts: Optional[int] = None,
        now_ms: Optional[int] = None,
    ) -> ReadResult:
        route_cache = cache or RouteCache(self.authority)
        try:
            return self.read_key(key, read_ts=read_ts, cache=route_cache, now_ms=now_ms)
        except StaleRouteError:
            route_cache.refresh()
            self.metrics.route_refreshes += 1
            self.emit("route.refreshed", f"route cache refreshed after stale read for {key}", now_ms)
            return self.read_key(key, read_ts=read_ts, cache=route_cache, now_ms=now_ms)

    def scan_range(
        self,
        start: Optional[str],
        end: Optional[str],
        *,
        read_ts: Optional[int] = None,
        now_ms: Optional[int] = None,
    ) -> ScanResult:
        timestamp = self.time_now(now_ms)
        requested = KeyRange(start, end)
        overlapping = sorted(
            (descriptor for descriptor in self.authority.active.values() if descriptor.key_range.overlaps(requested)),
            key=lambda item: item.range_id,
        )
        if not overlapping:
            raise RangeLeaseError("scan range matches no active range", details={"start": start, "end": end})

        effective_read_ts = self.timestamps.value if read_ts is None else read_ts
        rows: dict[str, Version] = {}
        segments: list[ScanSegment] = []
        for descriptor in overlapping:
            intersection = descriptor.key_range.intersection(requested)
            lease = self.leases.validate(self.current_lease(descriptor.range_id), timestamp)
            segment_rows = self.store.scan(intersection, effective_read_ts)
            overlap_keys = set(rows) & set(segment_rows)
            if overlap_keys:
                raise RangeLeaseError(
                    "scan segments overlap",
                    code="CROSS_RANGE_MIXED_RESULT",
                    details={"overlap_keys": sorted(overlap_keys)},
                )
            rows.update(segment_rows)
            segments.append(
                ScanSegment(
                    range_id=descriptor.range_id,
                    bounds=descriptor.key_range.as_dict(),
                    metadata_version=descriptor.version,
                    lease_term=lease.term,
                    node_id=lease.node_id,
                    row_count=len(segment_rows),
                )
            )

        result = ScanResult(
            rows=rows,
            segments=tuple(segments),
            read_ts=effective_read_ts,
            start=start,
            end=end,
        )
        self.scan_observations.append(result)
        self.metrics.successful_scans += 1
        self.emit(
            "scan.completed",
            f"scan [{start}, {end}) at ts={effective_read_ts} across {len(segments)} ranges",
            timestamp,
            result=result.as_dict(),
        )
        return result

    def commit_transaction(
        self,
        transaction: Transaction,
        *,
        lease: Optional[Lease] = None,
        commit_ts: Optional[int] = None,
        now_ms: Optional[int] = None,
        acknowledge: bool = False,
    ) -> CommitResult:
        timestamp = self.time_now(now_ms)

        if lease is None:
            lease = self.current_lease(transaction.range_id)
        else:
            try:
                lease = self.leases.validate(lease, timestamp)
            except FencedLeaseError:
                self.metrics.fenced_commit_rejections += 1
                self.emit(
                    "transaction.commit_fenced",
                    f"stale lease {lease.as_dict()} rejected for txn {transaction.txn_id}",
                    timestamp,
                    txn_id=transaction.txn_id,
                    lease=lease.as_dict(),
                )
                raise
            if lease.range_id != transaction.range_id:
                from .model import NotLeaseholderError

                raise NotLeaseholderError(
                    "commit lease does not own transaction range",
                    details={"lease": lease.as_dict(), "range_id": transaction.range_id},
                )

        descriptor = self.authority.active.get(transaction.range_id)
        if descriptor is None:
            raise RangeLeaseError("transaction range is no longer active", details={"range_id": transaction.range_id})
        for mutation in transaction.mutations:
            if not descriptor.key_range.contains(mutation.key):
                raise RangeLeaseError(
                    "transaction mutation is outside its routed range",
                    code="KEY_OUT_OF_RANGE",
                    details={"key": mutation.key, "bounds": descriptor.key_range.as_dict()},
                )

        registered = self.transactions.register(transaction)
        if registered.status == "COMMITTED":
            self.metrics.duplicate_commit_requests += 1
            self.emit(
                "transaction.duplicate_commit",
                f"duplicate commit for confirmed txn {registered.txn_id} is idempotent",
                timestamp,
                txn_id=registered.txn_id,
                original_commit_ts=registered.commit_ts,
                offered_commit_ts=commit_ts,
            )
            return CommitResult(
                transaction=registered,
                duplicate=True,
                applied_mutations=0,
                commit_ts=int(registered.commit_ts or 0),
                acknowledged=registered.acknowledged,
            )

        effective_commit_ts = commit_ts if commit_ts is not None else transaction.commit_ts
        if effective_commit_ts is None:
            effective_commit_ts = self.timestamps.next()
        else:
            self.timestamps.advance_to(effective_commit_ts)

        registered.status = "COMMITTED"
        registered.commit_ts = effective_commit_ts
        registered.committed_at_ms = timestamp
        registered.lease_term = lease.term
        applied = self.store.apply_transaction(registered, effective_commit_ts, descriptor.range_id)
        self.metrics.committed_transactions += 1

        if acknowledge or registered.acknowledged:
            registered.acknowledged = True
            self.acknowledged[registered.txn_id] = registered
            self.metrics.acknowledged_transactions = len(self.acknowledged)

        self.emit(
            "transaction.committed",
            f"txn {registered.txn_id} committed at ts={effective_commit_ts}",
            timestamp,
            txn=registered.as_dict(),
            lease=lease.as_dict(),
            applied_mutations=applied,
            acknowledged=registered.acknowledged,
        )
        self.observe_resources()
        return CommitResult(
            transaction=registered,
            duplicate=False,
            applied_mutations=applied,
            commit_ts=effective_commit_ts,
            acknowledged=registered.acknowledged,
        )

    def acknowledge_transaction(self, txn_id: str, *, now_ms: Optional[int] = None) -> Transaction:
        timestamp = self.time_now(now_ms)
        transaction = self.transactions.get(txn_id)
        if transaction is None:
            raise RangeLeaseError("unknown transaction", details={"txn_id": txn_id})
        if transaction.status != "COMMITTED":
            raise TransactionAlreadyCommitted(
                "only committed transactions can be acknowledged",
                code="TRANSACTION_NOT_COMMITTED",
                details={"txn_id": txn_id, "status": transaction.status},
            )
        if not transaction.acknowledged:
            transaction.acknowledged = True
            self.acknowledged[txn_id] = transaction
            self.metrics.acknowledged_transactions = len(self.acknowledged)
        self.emit("transaction.acknowledged", f"client acknowledged {txn_id}", timestamp, txn_id=txn_id)
        return transaction

    def rollback_transaction(
        self,
        txn_id: str,
        *,
        lease: Optional[Lease] = None,
        now_ms: Optional[int] = None,
    ) -> Transaction:
        timestamp = self.time_now(now_ms)
        if lease is not None:
            self.leases.validate(lease, timestamp)
        transaction = self.transactions.get(txn_id)
        if transaction is None:
            raise RangeLeaseError("unknown transaction", details={"txn_id": txn_id})
        if transaction.status == "COMMITTED":
            raise TransactionAlreadyCommitted(
                "a confirmed committed transaction cannot be rolled back",
                details={"txn_id": txn_id, "commit_ts": transaction.commit_ts},
            )
        transaction.status = "ROLLED_BACK"
        self.emit("transaction.rolled_back", f"pending txn {txn_id} rolled back", timestamp, txn_id=txn_id)
        return transaction

    def transfer_lease(
        self,
        range_id: int,
        node_id: str,
        now_ms: int,
        *,
        reason: str = "lease-transfer",
        duration_ms: Optional[int] = None,
    ) -> Lease:
        previous = self.leases.get(range_id)
        new_lease = self.leases.install(range_id, node_id, now_ms, duration_ms=duration_ms)
        self.closed.rebind(range_id, new_lease, now_ms)
        self.metrics.lease_transfers += 1
        self.emit(
            "lease.transferred",
            f"range {range_id} lease moved to {node_id} term {new_lease.term}",
            now_ms,
            reason=reason,
            previous_lease=previous.as_dict() if previous else None,
            new_lease=new_lease.as_dict(),
        )
        self.observe_resources()
        return new_lease

    def advance_closed_timestamp(self, range_id: int, lease: Lease, timestamp: int, now_ms: int) -> Any:
        state = self.closed.advance(lease, timestamp, now_ms, self.leases)
        self.metrics.closed_advances += 1
        self.emit(
            "closed_timestamp.advanced",
            f"range {range_id} closed timestamp advanced to {timestamp}",
            now_ms,
            closed=state.as_dict(),
            lease=lease.as_dict(),
        )
        return state

    def split_range(self, parent_id: int, split_key: str, now_ms: int) -> SplitResult:
        parent = self.authority.get(parent_id)
        parent_lease = self.leases.get(parent_id)
        parent_closed = self.closed.get(parent_id)
        outcome = self.authority.split(parent_id, split_key, now_ms)

        self.leases.retire(parent_id)
        self.closed.retire(parent_id)
        child_leases: dict[int, Lease] = {}
        inherited_ts = parent_closed.timestamp if parent_closed is not None else 0
        parent_node = parent_lease.node_id if parent_lease is not None else self.node_ids[0]
        for child in (outcome.left, outcome.right):
            child_lease = self.leases.install(child.range_id, parent_node, now_ms)
            self.closed.initialize(child.range_id, child_lease, inherited_ts, now_ms)
            child_leases[child.range_id] = child_lease

        self.metrics.splits += 1
        self.emit(
            "range.split_committed",
            f"range {parent_id} split at {split_key} into {outcome.left.range_id},{outcome.right.range_id}",
            now_ms,
            split_key=split_key,
            outcome={
                "parent": outcome.parent.as_dict(),
                "left": outcome.left.as_dict(),
                "right": outcome.right.as_dict(),
                "metadata_version": outcome.metadata_version,
            },
            child_leases={str(key): value.as_dict() for key, value in child_leases.items()},
            inherited_closed_timestamp=inherited_ts,
        )
        self.observe_resources()
        return SplitResult(outcome=outcome, child_leases=child_leases, inherited_closed_ts=inherited_ts)

    def merge_ranges(self, left_id: int, right_id: int, now_ms: int) -> MergeResult:
        outcome = self.authority.merge(left_id, right_id, now_ms)
        left_lease = self.leases.get(outcome.left.range_id)
        right_lease = self.leases.get(outcome.right.range_id)
        left_closed = self.closed.get(outcome.left.range_id)
        right_closed = self.closed.get(outcome.right.range_id)

        self.leases.retire(outcome.left.range_id)
        self.leases.retire(outcome.right.range_id)
        self.closed.retire(outcome.left.range_id)
        self.closed.retire(outcome.right.range_id)

        node_id = left_lease.node_id if left_lease is not None else (right_lease.node_id if right_lease else self.node_ids[0])
        merged_lease = self.leases.install(outcome.merged.range_id, node_id, now_ms)
        merged_ts = max(
            left_closed.timestamp if left_closed is not None else 0,
            right_closed.timestamp if right_closed is not None else 0,
        )
        self.closed.initialize(outcome.merged.range_id, merged_lease, merged_ts, now_ms)

        self.metrics.merges += 1
        self.emit(
            "range.merge_committed",
            f"ranges {outcome.left.range_id},{outcome.right.range_id} merged into {outcome.merged.range_id}",
            now_ms,
            outcome={
                "left": outcome.left.as_dict(),
                "right": outcome.right.as_dict(),
                "merged": outcome.merged.as_dict(),
                "metadata_version": outcome.metadata_version,
            },
            merged_lease=merged_lease.as_dict(),
            merged_closed_timestamp=merged_ts,
        )
        self.observe_resources()
        return MergeResult(outcome=outcome, merged_lease=merged_lease, merged_closed_ts=merged_ts)

    def partition_node(self, node_id: str, now_ms: int) -> None:
        timestamp = self.time_now(now_ms)
        self.network_partitions.add(node_id)
        self.emit("network.partition", f"node {node_id} network partitioned", timestamp, node_id=node_id)

    def heal_node(self, node_id: str, now_ms: int) -> list[dict[str, Any]]:
        timestamp = self.time_now(now_ms)
        self.network_partitions.discard(node_id)
        rejections = self.deliver_heartbeat_queue(timestamp)
        self.emit(
            "network.healed",
            f"node {node_id} network healed; {len(rejections)} stale messages rejected",
            timestamp,
            node_id=node_id,
            stale_message_rejections=rejections,
        )
        return rejections

    def queue_lease_heartbeat(self, lease: Lease, *, sent_at_ms: int, kind: str = "heartbeat") -> None:
        self.heartbeat_queue.append({"kind": kind, "lease": lease, "sent_at_ms": sent_at_ms})

    def deliver_heartbeat_queue(self, now_ms: int) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        while self.heartbeat_queue:
            message = self.heartbeat_queue.pop(0)
            lease: Lease = message["lease"]
            try:
                self.leases.receive_heartbeat(lease, now_ms)
            except FencedLeaseError as exc:
                self.metrics.fenced_heartbeat_rejections += 1
                record = {"ok": False, "kind": message["kind"], "lease": lease.as_dict(), "error": exc.code, "at_ms": now_ms}
                self.heartbeat_rejections.append(record)
                results.append(record)
            else:
                results.append({"ok": True, "kind": message["kind"], "lease": lease.as_dict(), "at_ms": now_ms})
        return results

    def renew_lease(self, lease: Lease, now_ms: int) -> Lease:
        try:
            return self.leases.renew(lease, now_ms)
        except FencedLeaseError as exc:
            self.metrics.fenced_renew_rejections += 1
            record = {"lease": lease.as_dict(), "at_ms": now_ms, "error": exc.code, "details": exc.details}
            self.renewal_rejections.append(record)
            self.emit("lease.renew_fenced", f"old lease renewal rejected at {now_ms}", now_ms, **record)
            raise

    def record_recovery(
        self,
        fault_id: str,
        *,
        started_at_ms: int,
        converged_at_ms: int,
        affected_ranges: tuple[int, ...] | list[int],
        note: str = "",
    ) -> dict[str, Any]:
        elapsed = converged_at_ms - started_at_ms
        if elapsed < 0:
            raise ValueError("recovery convergence precedes fault start")
        if elapsed > self.limits.recovery_deadline_ms:
            from .model import RecoveryDeadlineExceeded

            raise RecoveryDeadlineExceeded(
                "fault convergence exceeded three-second budget",
                details={
                    "fault_id": fault_id,
                    "elapsed_ms": elapsed,
                    "deadline_ms": self.limits.recovery_deadline_ms,
                },
            )
        record = {
            "fault_id": fault_id,
            "started_at_ms": started_at_ms,
            "converged_at_ms": converged_at_ms,
            "elapsed_ms": elapsed,
            "deadline_ms": self.limits.recovery_deadline_ms,
            "affected_ranges": list(affected_ranges),
            "note": note,
        }
        self.recoveries.append(record)
        self.metrics.recovery_records += 1
        self.emit("recovery.converged", f"{fault_id} converged in {elapsed}ms", converged_at_ms, recovery=record)
        return record

    def mark_unaffected_operation(self) -> None:
        self.metrics.unaffected_successful_operations += 1

    def resource_report(self) -> dict[str, Any]:
        self.observe_resources()
        return {
            "limits": self.limits.as_dict(),
            "accountant": self.accountant.report(),
            "waiting_requests": self.requests.report(),
            "leases": self.leases.report(),
            "closed_timestamps": self.closed.report(),
            "storage": self.store.report(),
            "transactions": {
                "current_count": len(self.transactions.records),
                "limit_count": self.limits.max_transactions,
                "committed": len(self.transactions.committed()),
                "acknowledged": len(self.transactions.acknowledged()),
            },
            "events": {"current_count": len(self.events.events), "limit_count": self.events.limit},
        }

    def snapshot_dict(self) -> dict[str, Any]:
        return {
            "metadata_version": self.authority.version,
            "ranges": [descriptor.as_dict() for descriptor in self.authority.active.values()],
            "leases": [lease.as_dict() for lease in self.leases.current.values()],
            "closed_timestamps": [state.as_dict() for state in self.closed.current.values()],
            "metrics": self.metrics.as_dict(),
            "resources": self.resource_report(),
        }
