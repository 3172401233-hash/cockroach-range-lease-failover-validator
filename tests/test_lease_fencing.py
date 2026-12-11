import unittest

from range_lease_failover.bounded import RequestLedger
from range_lease_failover.model import FencedLeaseError, LimitExceeded, ResourceLimits
from range_lease_failover.leases import LeaseAuthority


class LeaseFencingTests(unittest.TestCase):
    def test_transfer_increments_term_and_fences_old_token(self):
        authority = LeaseAuthority(ResourceLimits())
        old = authority.install(1, "node-a", 0)
        new = authority.install(1, "node-b", 100)

        self.assertEqual(old.term, 1)
        self.assertEqual(new.term, 2)
        self.assertEqual(authority.current[1], new)
        authority.validate(new, 100)
        with self.assertRaises(FencedLeaseError) as caught:
            authority.validate(old, 100)
        self.assertEqual(caught.exception.code, "FENCED_LEASE")

    def test_delayed_heartbeat_and_renewal_cannot_resurrect_old_generation(self):
        authority = LeaseAuthority(ResourceLimits(lease_duration_ms=10_000))
        old = authority.install(1, "node-a", 0)
        authority.install(1, "node-b", 800)

        with self.assertRaises(FencedLeaseError):
            authority.receive_heartbeat(old, 2_000)
        with self.assertRaises(FencedLeaseError):
            authority.renew(old, 2_050)
        self.assertEqual(authority.current[1].node_id, "node-b")
        self.assertEqual(authority.stale_message_rejections, 2)

    def test_generation_history_is_bounded(self):
        authority = LeaseAuthority(ResourceLimits(max_lease_generations_per_range=2))
        leases = [authority.install(7, "node-a", index * 10) for index in range(4)]
        history = authority.history[7]
        self.assertEqual(len(history), 2)
        self.assertEqual(list(history), leases[-2:])
        self.assertEqual(authority.terms[7], 4)

    def test_lease_slot_limit(self):
        authority = LeaseAuthority(ResourceLimits(max_ranges=1, max_lease_slots=1))
        authority.install(1, "node-a", 0)
        with self.assertRaises(LimitExceeded):
            authority.install(2, "node-b", 0)


class RequestLedgerTests(unittest.TestCase):
    def test_waiting_request_cap_and_high_water(self):
        ledger = RequestLedger(capacity=2)
        from range_lease_failover.model import ClientRequest

        first = ClientRequest("r1", "read", 0)
        second = ClientRequest("r2", "write", 1)
        ledger.open(first)
        ledger.open(second)
        self.assertEqual(ledger.high_water, 2)
        with self.assertRaises(LimitExceeded):
            ledger.open(ClientRequest("r3", "read", 2))
        ledger.close("r1")
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger.report()["rejected_full"], 1)


if __name__ == "__main__":
    unittest.main()
