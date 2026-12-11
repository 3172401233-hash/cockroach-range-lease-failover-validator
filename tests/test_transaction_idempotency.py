import unittest

from range_lease_failover import (
    FencedLeaseError,
    Mutation,
    RangeLeaseCluster,
    ResourceLimits,
    Transaction,
    TransactionAlreadyCommitted,
)


class TransactionSafetyTests(unittest.TestCase):
    def setUp(self):
        self.cluster = RangeLeaseCluster(ResourceLimits())
        self.old_lease = self.cluster.current_lease(1)
        self.new_lease = self.cluster.transfer_lease(1, "node-b", 100)

    def test_committed_transaction_is_idempotent_on_retry(self):
        txn = Transaction("txn-once", 1, [Mutation("key-001000", "value")])
        first = self.cluster.commit_transaction(txn, lease=self.new_lease, commit_ts=1000, now_ms=110, acknowledge=True)
        second = self.cluster.commit_transaction(
            Transaction("txn-once", 1, [Mutation("key-001000", "value")]),
            lease=self.new_lease,
            commit_ts=1000,
            now_ms=120,
        )

        self.assertFalse(first.duplicate)
        self.assertTrue(second.duplicate)
        self.assertEqual(self.cluster.store.applied_mutation_count, 1)
        self.assertEqual(len(self.cluster.store.versions["key-001000"]), 1)
        self.assertEqual(self.cluster.store.read_value("key-001000", 1000), "value")

    def test_stale_lease_same_txn_is_fenced_before_commit(self):
        txn = Transaction("txn-race", 1, [Mutation("key-001000", "new")])
        committed = self.cluster.commit_transaction(txn, lease=self.new_lease, commit_ts=1000, now_ms=120, acknowledge=True)
        self.assertTrue(committed.acknowledged)

        stale = Transaction("txn-race", 1, [Mutation("key-001000", "old")])
        with self.assertRaises(FencedLeaseError):
            self.cluster.commit_transaction(stale, lease=self.old_lease, commit_ts=900, now_ms=130)

        self.assertEqual(self.cluster.metrics.fenced_commit_rejections, 1)
        self.assertEqual(self.cluster.store.read_value("key-001000", 1000), "new")
        self.assertIn("txn-race", self.cluster.acknowledged)

    def test_confirmed_transaction_cannot_rollback_after_lease_recovery(self):
        txn = Transaction("txn-confirmed", 1, [Mutation("key-001001", "keep")])
        self.cluster.commit_transaction(txn, lease=self.new_lease, commit_ts=1001, now_ms=140, acknowledge=True)

        self.cluster.partition_node("node-a", 150)
        self.cluster.queue_lease_heartbeat(self.old_lease, sent_at_ms=0)
        rejections = self.cluster.heal_node("node-a", 300)
        self.assertEqual(len(rejections), 1)
        with self.assertRaises(FencedLeaseError):
            self.cluster.rollback_transaction("txn-confirmed", lease=self.old_lease, now_ms=310)
        with self.assertRaises(TransactionAlreadyCommitted):
            self.cluster.rollback_transaction("txn-confirmed", now_ms=320)

        record = self.cluster.transactions.get("txn-confirmed")
        self.assertEqual(record.status, "COMMITTED")
        self.assertTrue(record.acknowledged)
        self.assertEqual(self.cluster.store.read_value("key-001001", 1001), "keep")

    def test_pending_transaction_can_rollback(self):
        txn = Transaction("txn-pending", 1, [Mutation("key-001002", "temporary")])
        self.cluster.transactions.register(txn)
        rolled_back = self.cluster.rollback_transaction("txn-pending", now_ms=200)
        self.assertEqual(rolled_back.status, "ROLLED_BACK")
        self.assertNotIn("txn-pending", self.cluster.acknowledged)

    def test_transaction_registry_cap(self):
        cluster = RangeLeaseCluster(ResourceLimits(max_transactions=2))
        for index in range(2):
            cluster.transactions.register(Transaction(f"txn-{index}", 1, []))
        with self.assertRaises(Exception):
            cluster.transactions.register(Transaction("txn-full", 1, []))


if __name__ == "__main__":
    unittest.main()
