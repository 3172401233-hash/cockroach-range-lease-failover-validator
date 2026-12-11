import unittest

from range_lease_failover import (
    Mutation,
    RangeLeaseCluster,
    ResourceLimits,
    RouteCache,
    StaleRouteError,
    Transaction,
)
from range_lease_failover.model import KeyRange


class SplitRoutingTests(unittest.TestCase):
    def setUp(self):
        self.cluster = RangeLeaseCluster(ResourceLimits())

    def test_stale_route_is_rejected_then_refreshed_to_unique_child(self):
        stale_cache = RouteCache(self.cluster.authority)
        split = self.cluster.split_range(1, "key-002000", 100)
        left_id = split.outcome.left.range_id
        right_id = split.outcome.right.range_id

        with self.assertRaises(StaleRouteError) as caught:
            self.cluster.read_key("key-001000", cache=stale_cache, now_ms=110)
        self.assertEqual(caught.exception.code, "STALE_ROUTE")
        self.assertEqual(self.cluster.metrics.stale_route_rejections, 1)

        stale_cache.refresh()
        result = self.cluster.read_key("key-001000", cache=stale_cache, now_ms=120)
        self.assertEqual(result.range_id, left_id)

        boundary = self.cluster.client_read_with_refresh("key-002000", now_ms=130)
        self.assertEqual(boundary.range_id, right_id)

    def test_scan_across_split_uses_same_timestamp_and_disjoint_segments(self):
        split = self.cluster.split_range(1, "key-002000", 100)
        left_lease = split.child_leases[split.outcome.left.range_id]
        right_lease = split.child_leases[split.outcome.right.range_id]
        self.cluster.commit_transaction(
            Transaction("left-txn", split.outcome.left.range_id, [Mutation("key-001500", "left")]),
            lease=left_lease,
            commit_ts=200,
            now_ms=110,
            acknowledge=True,
        )
        self.cluster.commit_transaction(
            Transaction("right-txn", split.outcome.right.range_id, [Mutation("key-002500", "right")]),
            lease=right_lease,
            commit_ts=201,
            now_ms=120,
            acknowledge=True,
        )

        scan = self.cluster.scan_range(None, "key-004000", read_ts=201, now_ms=130)
        self.assertEqual([segment.range_id for segment in scan.segments], [split.outcome.left.range_id, split.outcome.right.range_id])
        self.assertEqual(scan.values(), {"key-001500": "left", "key-002500": "right"})
        for key, version in scan.rows.items():
            containing = [
                segment
                for segment in scan.segments
                if KeyRange(segment.bounds["start"], segment.bounds["end"]).contains(key)
            ]
            self.assertEqual(len(containing), 1)

    def test_explicit_target_route_fence_rejects_retired_parent(self):
        split = self.cluster.split_range(1, "key-002000", 100)
        left_id = split.outcome.left.range_id

        with self.assertRaises(StaleRouteError):
            self.cluster.read_key(
                "key-001000",
                target_range_id=1,
                expected_metadata_version=1,
                now_ms=110,
            )

        result = self.cluster.read_key(
            "key-001000",
            target_range_id=left_id,
            expected_metadata_version=self.cluster.authority.version,
            now_ms=120,
        )
        self.assertEqual(result.range_id, left_id)

    def test_merge_restores_one_route_and_preserves_data(self):
        split = self.cluster.split_range(1, "key-002000", 100)
        left_id = split.outcome.left.range_id
        right_id = split.outcome.right.range_id
        self.cluster.commit_transaction(
            Transaction("merge-left", left_id, [Mutation("key-001500", "a")]),
            lease=split.child_leases[left_id],
            commit_ts=200,
            now_ms=110,
        )
        merged = self.cluster.merge_ranges(left_id, right_id, 200)
        result = self.cluster.read_key("key-001500", read_ts=200, now_ms=210)
        self.assertEqual(result.range_id, merged.outcome.merged.range_id)
        self.assertEqual(result.value, "a")
        self.assertEqual(len(self.cluster.authority.active), 3)


if __name__ == "__main__":
    unittest.main()
