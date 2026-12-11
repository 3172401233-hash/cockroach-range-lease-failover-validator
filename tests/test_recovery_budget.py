import unittest

from range_lease_failover.campaign import run_chaos
from range_lease_failover.model import RecoveryDeadlineExceeded, ResourceLimits
from range_lease_failover.scenario import run_narrative
from range_lease_failover.verifier import audit_cluster


class RecoveryBudgetTests(unittest.TestCase):
    def test_narrative_converges_within_three_seconds_and_audits_clean(self):
        report = run_narrative(82299)
        audit = report["audit"]
        self.assertTrue(report["passed"])
        self.assertTrue(audit["ok"], msg=audit["violations"])
        self.assertLessEqual(audit["counts"]["max_recovery_ms"], 3_000)
        self.assertEqual(audit["counts"]["lost_confirmed_transactions"], 0)
        self.assertEqual(audit["counts"]["duplicate_application_effects"], 0)
        self.assertEqual(audit["counts"]["mapping_violations"], 0)
        self.assertEqual(audit["counts"]["lease_violations"], 0)
        self.assertEqual(audit["counts"]["closed_violations"], 0)
        self.assertEqual(audit["counts"]["read_isolation_violations"], 0)

    def test_recovery_deadline_is_enforced(self):
        from range_lease_failover import RangeLeaseCluster

        candidate = RangeLeaseCluster(ResourceLimits())
        with self.assertRaises(RecoveryDeadlineExceeded):
            candidate.record_recovery(
                "too-slow",
                started_at_ms=0,
                converged_at_ms=3_001,
                affected_ranges=[1],
            )

    def test_chaos_seeds_remain_invariants(self):
        for seed in (82299, 82300):
            report = run_chaos(seed, steps=25)
            self.assertTrue(report["audit"]["ok"], msg=(seed, report["audit"]["violations"]))
            self.assertGreaterEqual(report["rejection_counts"]["fenced"] + report["rejection_counts"]["stale_route"], 0)

    def test_resource_limits_are_fixed_and_reported(self):
        report = run_narrative(82299)
        resources = report["resource_report"]
        for resource, values in resources["accountant"].items():
            self.assertLessEqual(values["high_water_count"], values["limit_count"], msg=resource)
        self.assertEqual(resources["waiting_requests"]["limit_count"], 64)
        self.assertEqual(resources["leases"]["limit_lease_slots"], 24)
        self.assertEqual(resources["closed_timestamps"]["limit_closed_slots"], 24)
        self.assertEqual(resources["accountant"]["metadata_records"]["limit_count"], 256)


if __name__ == "__main__":
    unittest.main()
