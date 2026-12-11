"""Lease generation fencing and closed-timestamp ownership."""

from __future__ import annotations

from collections import deque
from typing import Optional

from .model import (
    ClosedTimestamp,
    FencedLeaseError,
    Lease,
    LeaseExpiredError,
    ResourceLimits,
    StaleClosedTimestampError,
)


class LeaseAuthority:
    """One current lease per range plus monotonic fencing terms.

    A delayed heartbeat or renewal carrying an older term can never extend the
    current lease.  Network healing therefore cannot resurrect a superseded
    lease generation.
    """

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.current: dict[int, Lease] = {}
        self.terms: dict[int, int] = {}
        self.history: dict[int, deque[Lease]] = {}
        self.stale_message_rejections = 0

    def install(
        self,
        range_id: int,
        node_id: str,
        now_ms: int,
        *,
        duration_ms: Optional[int] = None,
        term: Optional[int] = None,
    ) -> Lease:
        if range_id not in self.current and len(self.current) >= self.limits.max_lease_slots:
            from .model import LimitExceeded

            raise LimitExceeded(
                "lease slot limit reached",
                code="LEASE_LIMIT_EXCEEDED",
                details={"limit": self.limits.max_lease_slots, "current": len(self.current)},
            )
        next_term = self.terms.get(range_id, 0) + 1 if term is None else term
        duration = self.limits.lease_duration_ms if duration_ms is None else duration_ms
        lease = Lease(
            range_id=range_id,
            node_id=node_id,
            term=next_term,
            granted_at_ms=now_ms,
            expires_at_ms=now_ms + duration,
        )
        self.current[range_id] = lease
        self.terms[range_id] = max(self.terms.get(range_id, 0), next_term)
        history = self.history.setdefault(
            range_id,
            deque(maxlen=self.limits.max_lease_generations_per_range),
        )
        history.append(lease)
        return lease

    def retire(self, range_id: int) -> Optional[Lease]:
        return self.current.pop(range_id, None)

    def get(self, range_id: int) -> Lease | None:
        return self.current.get(range_id)

    def validate(self, lease: Lease, now_ms: Optional[int] = None, *, require_unexpired: bool = True) -> Lease:
        current = self.current.get(lease.range_id)
        if current is None:
            raise FencedLeaseError(
                "lease generation no longer has an active range lease",
                details={"offered": lease.as_dict(), "current": None},
            )
        if lease.term != current.term or lease.node_id != current.node_id:
            self.stale_message_rejections += 1
            raise FencedLeaseError(
                "stale lease generation is fenced by the current lease term",
                details={"offered": lease.as_dict(), "current": current.as_dict()},
            )
        if require_unexpired and now_ms is not None and now_ms > current.expires_at_ms:
            raise LeaseExpiredError(
                "lease has expired",
                code="LEASE_EXPIRED",
                details={"lease": current.as_dict(), "now_ms": now_ms},
            )
        return current

    def renew(self, lease: Lease, now_ms: int, *, duration_ms: Optional[int] = None) -> Lease:
        current = self.validate(lease, now_ms)
        duration = self.limits.lease_duration_ms if duration_ms is None else duration_ms
        renewed = Lease(
            range_id=current.range_id,
            node_id=current.node_id,
            term=current.term,
            granted_at_ms=now_ms,
            expires_at_ms=now_ms + duration,
        )
        self.current[current.range_id] = renewed
        self.history[current.range_id].append(renewed)
        return renewed

    def receive_heartbeat(self, lease: Lease, now_ms: int) -> Lease:
        """Validate a heartbeat without changing expiry.

        A valid heartbeat proves the token is still the authoritative current
        generation.  An old heartbeat is counted and rejected.
        """
        return self.validate(lease, now_ms, require_unexpired=False)

    def high_water_history(self) -> int:
        return max((len(history) for history in self.history.values()), default=0)

    def report(self) -> dict[str, object]:
        return {
            "current_lease_slots": len(self.current),
            "limit_lease_slots": self.limits.max_lease_slots,
            "max_generation_history_per_range": self.high_water_history(),
            "limit_generation_history_per_range": self.limits.max_lease_generations_per_range,
            "stale_message_rejections": self.stale_message_rejections,
        }


class ClosedTimestampManager:
    """One current closed timestamp per active range, bound to a lease term."""

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.current: dict[int, ClosedTimestamp] = {}
        self.history: dict[int, deque[ClosedTimestamp]] = {}

    def initialize(self, range_id: int, lease: Lease, timestamp: int, now_ms: int) -> ClosedTimestamp:
        if range_id not in self.current and len(self.current) >= self.limits.max_closed_slots:
            from .model import LimitExceeded

            raise LimitExceeded(
                "closed timestamp slot limit reached",
                code="CLOSED_TIMESTAMP_LIMIT_EXCEEDED",
                details={"limit": self.limits.max_closed_slots, "current": len(self.current)},
            )
        state = ClosedTimestamp(range_id, timestamp, lease.term, now_ms)
        self.current[range_id] = state
        self._append_history(state)
        return state

    def rebind(self, range_id: int, lease: Lease, now_ms: int) -> ClosedTimestamp:
        previous = self.current.get(range_id)
        timestamp = previous.timestamp if previous is not None else 0
        return self.initialize(range_id, lease, timestamp, now_ms)

    def inherit(self, parent_range_id: int, child_range_id: int, lease: Lease, now_ms: int) -> ClosedTimestamp:
        parent = self.current.get(parent_range_id)
        timestamp = parent.timestamp if parent is not None else 0
        return self.initialize(child_range_id, lease, timestamp, now_ms)

    def retire(self, range_id: int) -> Optional[ClosedTimestamp]:
        return self.current.pop(range_id, None)

    def get(self, range_id: int) -> ClosedTimestamp | None:
        return self.current.get(range_id)

    def advance(self, lease: Lease, timestamp: int, now_ms: int, authority: LeaseAuthority) -> ClosedTimestamp:
        authority.validate(lease, now_ms)
        state = self.current.get(lease.range_id)
        if state is None:
            raise StaleClosedTimestampError(
                "closed timestamp state is missing for range",
                details={"range_id": lease.range_id},
            )
        if state.lease_term != lease.term:
            raise FencedLeaseError(
                "closed timestamp belongs to a different lease generation",
                details={"closed": state.as_dict(), "lease": lease.as_dict()},
            )
        if timestamp <= state.timestamp:
            raise StaleClosedTimestampError(
                "closed timestamp must advance monotonically",
                details={"current": state.timestamp, "requested": timestamp},
            )
        updated = ClosedTimestamp(lease.range_id, timestamp, lease.term, now_ms)
        self.current[lease.range_id] = updated
        self._append_history(updated)
        return updated

    def _append_history(self, state: ClosedTimestamp) -> None:
        history = self.history.setdefault(
            state.range_id,
            deque(maxlen=self.limits.max_closed_timestamp_records_per_range),
        )
        history.append(state)

    def high_water_history(self) -> int:
        return max((len(history) for history in self.history.values()), default=0)

    def report(self) -> dict[str, object]:
        return {
            "current_closed_slots": len(self.current),
            "limit_closed_slots": self.limits.max_closed_slots,
            "max_timestamp_history_per_range": self.high_water_history(),
            "limit_timestamp_history_per_range": self.limits.max_closed_timestamp_records_per_range,
        }
