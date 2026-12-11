"""Domain types and fixed resource limits for the range lease failover validator.

The model is intentionally process-local and deterministic.  It represents the
same safety boundaries that a CockroachDB-like SQL cluster must enforce, but it
does not open sockets or emulate a real database engine.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional


RECOVERY_DEADLINE_MS = 3_000
DEFAULT_LEASE_DURATION_MS = 10_000

KEY_ZERO = "key-000000"
KEY_ONE = "key-001000"
KEY_SPLIT = "key-002000"
KEY_MID = "key-005000"
KEY_LAST = "key-009000"


class RangeLeaseError(Exception):
    """Base class for deterministic protocol rejection."""

    code = "RANGE_LEASE_ERROR"

    def __init__(self, message: str, *, code: Optional[str] = None, details: Optional[dict[str, Any]] = None):
        super().__init__(message)
        if code:
            self.code = code
        self.details = details or {}


class LimitExceeded(RangeLeaseError):
    code = "LIMIT_EXCEEDED"


class FencedLeaseError(RangeLeaseError):
    code = "FENCED_LEASE"


class LeaseExpiredError(FencedLeaseError):
    code = "LEASE_EXPIRED"


class NotLeaseholderError(RangeLeaseError):
    code = "NOT_LEASEHOLDER"


class StaleRouteError(RangeLeaseError):
    code = "STALE_ROUTE"


class KeyOutOfRangeError(RangeLeaseError):
    code = "KEY_OUT_OF_RANGE"


class RangeNotFoundError(RangeLeaseError):
    code = "RANGE_NOT_FOUND"


class StaleClosedTimestampError(RangeLeaseError):
    code = "STALE_CLOSED_TIMESTAMP"


class TransactionError(RangeLeaseError):
    code = "TRANSACTION_ERROR"


class TransactionAlreadyCommitted(TransactionError):
    code = "TRANSACTION_ALREADY_COMMITTED"


class RecoveryDeadlineExceeded(RangeLeaseError):
    code = "RECOVERY_DEADLINE_EXCEEDED"


class InvariantViolation(RangeLeaseError):
    code = "INVARIANT_VIOLATION"


@dataclass(frozen=True)
class KeyRange:
    """Half-open key range ``[start, end)``.

    ``None`` means unbounded on that side.  Fixed-width ``key-%06d`` values make
    ordinary lexicographic ordering match the numeric ordering used in scenarios.
    """

    start: Optional[str]
    end: Optional[str]

    def contains(self, key: str) -> bool:
        lower_ok = self.start is None or key >= self.start
        upper_ok = self.end is None or key < self.end
        return lower_ok and upper_ok

    def split_at(self, split_key: str) -> tuple["KeyRange", "KeyRange"]:
        if not self.contains(split_key):
            raise ValueError(f"split key {split_key!r} is outside {self!r}")
        if split_key == self.start or split_key == self.end:
            raise ValueError(f"split key {split_key!r} must be strictly inside the range")
        return KeyRange(self.start, split_key), KeyRange(split_key, self.end)

    def overlaps(self, other: "KeyRange") -> bool:
        return self.lower_bound() < other.upper_bound() and other.lower_bound() < self.upper_bound()

    def adjacent_to(self, other: "KeyRange") -> bool:
        return self.end is not None and self.end == other.start or other.end is not None and other.end == self.start

    def intersection(self, other: "KeyRange") -> "KeyRange":
        starts = [value for value in (self.start, other.start) if value is not None]
        ends = [value for value in (self.end, other.end) if value is not None]
        return KeyRange(max(starts) if starts else None, min(ends) if ends else None)

    def lower_bound(self) -> str:
        return self.start if self.start is not None else ""

    def upper_bound(self) -> str:
        return self.end if self.end is not None else "\uffff"

    def as_dict(self) -> dict[str, Optional[str]]:
        return {"start": self.start, "end": self.end}


@dataclass(frozen=True)
class ResourceLimits:
    """Hard, injectable bounds for every mutable validator structure."""

    max_ranges: int = 24
    max_lease_slots: int = 24
    max_lease_generations_per_range: int = 32
    max_closed_slots: int = 24
    max_closed_timestamp_records_per_range: int = 32
    max_metadata_records: int = 256
    max_waiting_requests: int = 64
    max_transactions: int = 2_048
    max_events: int = 20_000
    recovery_deadline_ms: int = RECOVERY_DEADLINE_MS
    lease_duration_ms: int = DEFAULT_LEASE_DURATION_MS

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if name.endswith("_ms"):
                if value <= 0:
                    raise ValueError(f"{name} must be positive")
            elif value < 0:
                raise ValueError(f"{name} must be non-negative")
        if self.max_ranges < 1:
            raise ValueError("max_ranges must be at least one")
        if self.max_lease_slots < self.max_ranges:
            raise ValueError("lease slots must cover the maximum number of ranges")
        if self.max_closed_slots < self.max_ranges:
            raise ValueError("closed timestamp slots must cover the maximum number of ranges")

    def as_dict(self) -> dict[str, int]:
        return dict(vars(self))


class TimestampClock:
    """Monotonic logical commit-timestamp clock."""

    def __init__(self, initial: int = 100):
        if initial < 0:
            raise ValueError("timestamp clock must start non-negative")
        self.value = initial

    def next(self) -> int:
        self.value += 1
        return self.value

    def advance_to(self, value: int) -> int:
        if value < self.value:
            raise StaleClosedTimestampError("timestamp clock cannot move backwards", details={"value": value, "current": self.value})
        self.value = value
        return value


@dataclass(frozen=True)
class Event:
    seq: int
    at_ms: int
    kind: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "at_ms": self.at_ms,
            "kind": self.kind,
            "message": self.message,
            "details": self.details,
        }


class EventLog:
    def __init__(self, limit: int):
        self.limit = limit
        self.events: list[Event] = []

    def add(self, event: Event) -> Event:
        if len(self.events) >= self.limit:
            raise LimitExceeded(
                "event log limit reached",
                code="EVENT_LIMIT_EXCEEDED",
                details={"limit": self.limit, "current": len(self.events)},
            )
        self.events.append(event)
        return event

    def kinds(self, kind: str) -> list[Event]:
        return [event for event in self.events if event.kind == kind]

    def as_list(self) -> list[dict[str, Any]]:
        return [event.as_dict() for event in self.events]


@dataclass(frozen=True)
class Lease:
    range_id: int
    node_id: str
    term: int
    granted_at_ms: int
    expires_at_ms: int

    @property
    def fence_token(self) -> tuple[int, int]:
        return self.range_id, self.term

    def as_dict(self) -> dict[str, Any]:
        return {
            "range_id": self.range_id,
            "node_id": self.node_id,
            "term": self.term,
            "granted_at_ms": self.granted_at_ms,
            "expires_at_ms": self.expires_at_ms,
            "fence_token": list(self.fence_token),
        }


@dataclass(frozen=True)
class ClosedTimestamp:
    range_id: int
    timestamp: int
    lease_term: int
    updated_at_ms: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "range_id": self.range_id,
            "timestamp": self.timestamp,
            "lease_term": self.lease_term,
            "updated_at_ms": self.updated_at_ms,
        }


@dataclass(frozen=True)
class RangeDescriptor:
    range_id: int
    start_key: Optional[str]
    end_key: Optional[str]
    version: int
    created_at_ms: int
    split_from: Optional[int] = None
    merged_from: tuple[int, ...] = ()

    @property
    def key_range(self) -> KeyRange:
        return KeyRange(self.start_key, self.end_key)

    def as_dict(self) -> dict[str, Any]:
        return {
            "range_id": self.range_id,
            "start_key": self.start_key,
            "end_key": self.end_key,
            "version": self.version,
            "created_at_ms": self.created_at_ms,
            "split_from": self.split_from,
            "merged_from": list(self.merged_from),
        }


@dataclass(frozen=True)
class RouteSnapshot:
    metadata_version: int
    ranges: tuple[RangeDescriptor, ...]

    def route(self, key: str) -> RangeDescriptor:
        matches = [descriptor for descriptor in self.ranges if descriptor.key_range.contains(key)]
        if len(matches) != 1:
            raise RangeNotFoundError(
                "route snapshot does not contain exactly one range for key",
                details={"key": key, "matches": [item.range_id for item in matches]},
            )
        return matches[0]

    def as_dict(self) -> dict[str, Any]:
        return {
            "metadata_version": self.metadata_version,
            "ranges": [descriptor.as_dict() for descriptor in self.ranges],
        }


@dataclass(frozen=True)
class Mutation:
    key: str
    value: Any

    def as_dict(self) -> dict[str, Any]:
        return {"key": self.key, "value": self.value}


class TransactionStatus:
    PENDING = "PENDING"
    COMMITTED = "COMMITTED"
    ROLLED_BACK = "ROLLED_BACK"


@dataclass
class Transaction:
    txn_id: str
    range_id: int
    mutations: list[Mutation]
    created_at_ms: int = 0
    status: str = TransactionStatus.PENDING
    commit_ts: Optional[int] = None
    committed_at_ms: Optional[int] = None
    acknowledged: bool = False
    lease_term: Optional[int] = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.txn_id,
            "range_id": self.range_id,
            "mutations": [mutation.as_dict() for mutation in self.mutations],
            "created_at_ms": self.created_at_ms,
            "status": self.status,
            "commit_ts": self.commit_ts,
            "committed_at_ms": self.committed_at_ms,
            "acknowledged": self.acknowledged,
            "lease_term": self.lease_term,
        }


@dataclass
class ClientRequest:
    request_id: str
    kind: str
    opened_at_ms: int
    target_range_id: Optional[int] = None
    key: Optional[str] = None
    txn_id: Optional[str] = None
    status: str = "ACTIVE"

    def as_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "kind": self.kind,
            "opened_at_ms": self.opened_at_ms,
            "target_range_id": self.target_range_id,
            "key": self.key,
            "txn_id": self.txn_id,
            "status": self.status,
        }
