import unittest

from range_lease_failover.model import KeyRange, LimitExceeded, ResourceLimits
from range_lease_failover.topology import MetadataAuthority, RouteCache


class KeyRangeTests(unittest.TestCase):
    def test_half_open_split_assigns_boundary_to_right_range(self):
        parent = KeyRange(None, "key-004000")
        left, right = parent.split_at("key-002000")

        self.assertTrue(left.contains("key-001999"))
        self.assertFalse(left.contains("key-002000"))
        self.assertTrue(right.contains("key-002000"))
        self.assertTrue(right.contains("key-003999"))
        self.assertFalse(right.contains("key-004000"))

    def test_overlap_and_adjacency(self):
        left = KeyRange(None, "key-002000")
        right = KeyRange("key-002000", "key-004000")
        self.assertTrue(left.adjacent_to(right))
        self.assertTrue(left.overlaps(KeyRange("key-001999", "key-002001")))
        self.assertFalse(left.overlaps(right))


class MetadataAuthorityTests(unittest.TestCase):
    def test_split_and_merge_keep_unique_contiguous_partition(self):
        authority = MetadataAuthority(ResourceLimits())
        authority.add_initial(1, KeyRange(None, None), 0)
        split = authority.split(1, "key-002000", 10)
        self.assertEqual(authority.version, 2)
        self.assertEqual(authority.route("key-001999").range_id, split.left.range_id)
        self.assertEqual(authority.route("key-002000").range_id, split.right.range_id)

        merged = authority.merge(split.left.range_id, split.right.range_id, 20)
        self.assertEqual(len(authority.active), 1)
        self.assertEqual(authority.route("key-002000").range_id, merged.merged.range_id)
        authority.assert_partition_integrity()

    def test_stale_cache_version_is_detected_after_split(self):
        authority = MetadataAuthority(ResourceLimits())
        authority.add_initial(1, KeyRange(None, None), 0)
        cache = RouteCache(authority)
        self.assertFalse(cache.is_stale)

        authority.split(1, "key-002000", 10)
        self.assertTrue(cache.is_stale)
        refreshed = cache.refresh()
        self.assertEqual(refreshed.metadata_version, authority.version)
        self.assertEqual(cache.route("key-002000").range_id, authority.route("key-002000").range_id)
        self.assertEqual(cache.route("key-009999").range_id, authority.route("key-009999").range_id)

    def test_metadata_history_cap_is_enforced(self):
        limits = ResourceLimits(max_metadata_records=4)
        authority = MetadataAuthority(limits)
        authority.add_initial(1, KeyRange(None, None), 0)
        authority.split(1, "key-002000", 10)
        with self.assertRaises(LimitExceeded):
            authority.split(2, "key-001000", 20)


if __name__ == "__main__":
    unittest.main()
