import unittest

from range_lease_failover.leases import ClosedTimestampManager, LeaseAuthority
from range_lease_failover.model import FencedLeaseError, ResourceLimits, StaleClosedTimestampError


class ClosedTimestampTests(unittest.TestCase):
    def setUp(self):
        self.limits = ResourceLimits()
        self.leases = LeaseAuthority(self.limits)
        self.closed = ClosedTimestampManager(self.limits)
        self.lease = self.leases.install(1, "node-a", 0)
        self.closed.initialize(1, self.lease, 100, 0)

    def test_advance_is_monotonic_and_bound_to_current_term(self):
        state = self.closed.advance(self.lease, 101, 10, self.leases)
        self.assertEqual(state.timestamp, 101)
        self.assertEqual(state.lease_term, 1)
        with self.assertRaises(StaleClosedTimestampError):
            self.closed.advance(self.lease, 101, 20, self.leases)

    def test_old_lease_cannot_advance_closed_timestamp(self):
        old = self.lease
        new = self.leases.install(1, "node-b", 100)
        self.closed.rebind(1, new, 100)
        with self.assertRaises(FencedLeaseError):
            self.closed.advance(old, 200, 110, self.leases)
        state = self.closed.advance(new, 200, 110, self.leases)
        self.assertEqual(state.lease_term, 2)
        self.assertEqual(state.timestamp, 200)

    def test_split_inherits_and_merge_takes_max_closed_timestamp(self):
        self.closed.advance(self.lease, 500, 10, self.leases)
        left_lease = self.leases.install(2, "node-a", 20)
        right_lease = self.leases.install(3, "node-a", 20)
        left = self.closed.initialize(2, left_lease, self.closed.current[1].timestamp, 20)
        right = self.closed.initialize(3, right_lease, 700, 20)
        self.assertEqual(left.timestamp, 500)
        self.assertEqual(right.timestamp, 700)

        merged_lease = self.leases.install(4, "node-a", 30)
        merged_ts = max(self.closed.current[2].timestamp, self.closed.current[3].timestamp)
        merged = self.closed.initialize(4, merged_lease, merged_ts, 30)
        self.assertEqual(merged.timestamp, 700)


if __name__ == "__main__":
    unittest.main()
