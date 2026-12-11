"""Bounded request tracking and resource high-water accounting."""

from __future__ import annotations

from collections import deque
from typing import Any, Iterator

from .model import ClientRequest, LimitExceeded, ResourceLimits


class RequestLedger:
    """Fixed-capacity active/waiting request table.

    Requests that have completed are removed from this live table.  Their audit
    trail remains in the event log and explicit observation records.
    """

    def __init__(self, capacity: int):
        if capacity < 1:
            raise ValueError("request capacity must be positive")
        self.capacity = capacity
        self.active: dict[str, ClientRequest] = {}
        self.high_water = 0
        self.total_opened = 0
        self.total_closed = 0
        self.rejected_full = 0

    def open(self, request: ClientRequest) -> ClientRequest:
        if len(self.active) >= self.capacity:
            self.rejected_full += 1
            raise LimitExceeded(
                "waiting request limit reached",
                code="WAITING_REQUEST_LIMIT_EXCEEDED",
                details={"limit": self.capacity, "current": len(self.active), "request_id": request.request_id},
            )
        self.active[request.request_id] = request
        self.total_opened += 1
        self.high_water = max(self.high_water, len(self.active))
        return request

    def close(self, request_id: str, status: str = "COMPLETED") -> ClientRequest | None:
        request = self.active.pop(request_id, None)
        if request is not None:
            request.status = status
            self.total_closed += 1
        return request

    def get(self, request_id: str) -> ClientRequest | None:
        return self.active.get(request_id)

    def __len__(self) -> int:
        return len(self.active)

    def items(self) -> Iterator[tuple[str, ClientRequest]]:
        return iter(self.active.items())

    def report(self) -> dict[str, Any]:
        return {
            "high_water_count": self.high_water,
            "limit_count": self.capacity,
            "active_count": len(self.active),
            "total_opened": self.total_opened,
            "total_closed": self.total_closed,
            "rejected_full": self.rejected_full,
        }


class ResourceAccountant:
    """Tracks live resource counts and their maximum observed values."""

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.high_water: dict[str, int] = {}
        self.limits_by_resource: dict[str, int] = {
            "ranges": limits.max_ranges,
            "lease_slots": limits.max_lease_slots,
            "lease_generation_history_per_range": limits.max_lease_generations_per_range,
            "closed_slots": limits.max_closed_slots,
            "closed_timestamp_history_per_range": limits.max_closed_timestamp_records_per_range,
            "metadata_records": limits.max_metadata_records,
            "waiting_requests": limits.max_waiting_requests,
            "transactions": limits.max_transactions,
            "events": limits.max_events,
        }

    def observe(self, resource: str, current: int) -> None:
        if resource not in self.limits_by_resource:
            raise KeyError(f"unknown resource {resource}")
        self.high_water[resource] = max(self.high_water.get(resource, 0), current)

    def enforce(self, resource: str, current: int) -> None:
        limit = self.limits_by_resource[resource]
        self.observe(resource, current)
        if current > limit:
            raise LimitExceeded(
                f"{resource} limit reached",
                code="RESOURCE_LIMIT_EXCEEDED",
                details={"resource": resource, "limit": limit, "current": current},
            )

    def report(self) -> dict[str, dict[str, int]]:
        return {
            resource: {
                "high_water_count": self.high_water.get(resource, 0),
                "limit_count": limit,
                "current_count": self.high_water.get(resource, 0),
            }
            for resource, limit in self.limits_by_resource.items()
        }


def bounded_deque(maxlen: int) -> deque:
    return deque(maxlen=maxlen)
