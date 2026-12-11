"""Versioned range metadata and split/merge routing."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Optional

from .model import (
    KeyRange,
    LimitExceeded,
    InvariantViolation,
    RangeDescriptor,
    RangeNotFoundError,
    ResourceLimits,
    RouteSnapshot,
    StaleRouteError,
)


@dataclass(frozen=True)
class SplitOutcome:
    parent: RangeDescriptor
    left: RangeDescriptor
    right: RangeDescriptor
    metadata_version: int


@dataclass(frozen=True)
class MergeOutcome:
    left: RangeDescriptor
    right: RangeDescriptor
    merged: RangeDescriptor
    metadata_version: int


class MetadataAuthority:
    """Authoritative, monotonic range partition.

    Every split/merge publishes a new global metadata version and atomically
    replaces the active descriptors.  Old descriptors are retained only in a
    bounded history for audit/fencing diagnostics.
    """

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.version = 0
        self.active: dict[int, RangeDescriptor] = {}
        self.history: deque[RangeDescriptor] = deque(maxlen=limits.max_metadata_records)
        self.next_range_id = 1

    def add_initial(self, range_id: int, key_range: KeyRange, now_ms: int) -> RangeDescriptor:
        if range_id in self.active:
            raise ValueError(f"range {range_id} already exists")
        if len(self.active) >= self.limits.max_ranges:
            raise LimitExceeded(
                "maximum range count reached",
                code="MAX_RANGES_EXCEEDED",
                details={"limit": self.limits.max_ranges},
            )
        descriptor = RangeDescriptor(
            range_id=range_id,
            start_key=key_range.start,
            end_key=key_range.end,
            version=1,
            created_at_ms=now_ms,
        )
        self.active[range_id] = descriptor
        self.version = 1
        self.next_range_id = max(self.next_range_id, range_id + 1)
        return descriptor

    def get(self, range_id: int) -> RangeDescriptor:
        try:
            return self.active[range_id]
        except KeyError as exc:
            raise RangeNotFoundError(f"active range {range_id} not found", details={"range_id": range_id}) from exc

    def route(self, key: str) -> RangeDescriptor:
        matches = [descriptor for descriptor in self.active.values() if descriptor.key_range.contains(key)]
        if len(matches) != 1:
            raise RangeNotFoundError(
                "authoritative partition does not map key to exactly one range",
                details={"key": key, "matches": [item.range_id for item in matches]},
            )
        return matches[0]

    def snapshot(self) -> RouteSnapshot:
        return RouteSnapshot(metadata_version=self.version, ranges=tuple(sorted(self.active.values(), key=lambda item: item.range_id)))

    def split(self, parent_id: int, split_key: str, now_ms: int) -> SplitOutcome:
        parent = self.get(parent_id)
        left_range, right_range = parent.key_range.split_at(split_key)
        if len(self.active) + 1 > self.limits.max_ranges:
            raise LimitExceeded(
                "split would exceed maximum range count",
                code="MAX_RANGES_EXCEEDED",
                details={"limit": self.limits.max_ranges, "current": len(self.active)},
            )
        if len(self.active) + len(self.history) + 2 > self.limits.max_metadata_records:
            raise LimitExceeded(
                "split metadata history limit reached",
                code="METADATA_LIMIT_EXCEEDED",
                details={"limit": self.limits.max_metadata_records},
            )

        self.version += 1
        left_id = self.next_range_id
        right_id = self.next_range_id + 1
        self.next_range_id += 2

        left = RangeDescriptor(
            range_id=left_id,
            start_key=left_range.start,
            end_key=left_range.end,
            version=self.version,
            created_at_ms=now_ms,
            split_from=parent_id,
        )
        right = RangeDescriptor(
            range_id=right_id,
            start_key=right_range.start,
            end_key=right_range.end,
            version=self.version,
            created_at_ms=now_ms,
            split_from=parent_id,
        )

        del self.active[parent_id]
        self.history.append(parent)
        self.active[left_id] = left
        self.active[right_id] = right
        self.assert_partition_integrity()
        return SplitOutcome(parent=parent, left=left, right=right, metadata_version=self.version)

    def merge(self, left_id: int, right_id: int, now_ms: int) -> MergeOutcome:
        first = self.get(left_id)
        second = self.get(right_id)
        first_range = first.key_range
        second_range = second.key_range
        if not first_range.adjacent_to(second_range) and not second_range.adjacent_to(first_range):
            raise ValueError("merge requires two adjacent ranges")

        if first_range.lower_bound() <= second_range.lower_bound():
            left, right = first, second
            merged_range = KeyRange(first_range.start, second_range.end)
        else:
            left, right = second, first
            merged_range = KeyRange(second_range.start, first_range.end)

        if len(self.active) + len(self.history) + 1 > self.limits.max_metadata_records:
            raise LimitExceeded(
                "merge metadata history limit reached",
                code="METADATA_LIMIT_EXCEEDED",
                details={"limit": self.limits.max_metadata_records},
            )

        self.version += 1
        merged_id = self.next_range_id
        self.next_range_id += 1
        merged = RangeDescriptor(
            range_id=merged_id,
            start_key=merged_range.start,
            end_key=merged_range.end,
            version=self.version,
            created_at_ms=now_ms,
            merged_from=(left.range_id, right.range_id),
        )

        del self.active[left.range_id]
        del self.active[right.range_id]
        self.history.append(left)
        self.history.append(right)
        self.active[merged_id] = merged
        self.assert_partition_integrity()
        return MergeOutcome(left=left, right=right, merged=merged, metadata_version=self.version)

    def validate_target(self, target_range_id: int, key: str, expected_version: int) -> RangeDescriptor:
        descriptor = self.active.get(target_range_id)
        if descriptor is None or expected_version < self.version:
            current = self.route(key)
            raise StaleRouteError(
                "request used a superseded or unknown range route",
                code="STALE_ROUTE",
                details={
                    "target_range_id": target_range_id,
                    "expected_metadata_version": expected_version,
                    "authoritative_version": self.version,
                    "current_range_id": current.range_id,
                    "current_bounds": current.key_range.as_dict(),
                },
            )
        if not descriptor.key_range.contains(key):
            raise StaleRouteError(
                "key is not contained by the routed active range",
                code="KEY_OUT_OF_RANGE",
                details={
                    "target_range_id": target_range_id,
                    "key": key,
                    "bounds": descriptor.key_range.as_dict(),
                    "current_range_id": self.route(key).range_id,
                },
            )
        return descriptor

    def assert_partition_integrity(self) -> None:
        ranges = sorted(self.active.values(), key=lambda item: (item.start_key is not None, item.start_key or ""))
        if not ranges:
            return
        if ranges[0].start_key is not None:
            raise InvariantViolation("range partition must start at unbounded lower key")
        if ranges[-1].end_key is not None:
            raise InvariantViolation("range partition must end at unbounded upper key")
        for previous, current in zip(ranges, ranges[1:]):
            if previous.end_key != current.start_key:
                raise InvariantViolation(
                    "range partition has a gap or overlap",
                    details={"previous": previous.as_dict(), "current": current.as_dict()},
                )


class RouteCache:
    """A client/node route cache with explicit monotonic version refresh."""

    def __init__(self, authority: MetadataAuthority):
        self.authority = authority
        self.snapshot = authority.snapshot()
        self.metadata_version = self.snapshot.metadata_version
        self.refresh_count = 0

    def refresh(self) -> RouteSnapshot:
        self.snapshot = self.authority.snapshot()
        self.metadata_version = self.snapshot.metadata_version
        self.refresh_count += 1
        return self.snapshot

    def route(self, key: str) -> RangeDescriptor:
        return self.snapshot.route(key)

    @property
    def is_stale(self) -> bool:
        return self.metadata_version < self.authority.version
