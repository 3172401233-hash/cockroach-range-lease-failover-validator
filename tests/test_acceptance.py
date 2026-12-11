import unittest

from range_lease_failover.acceptance import run_validation
from range_lease_failover.legacy import run_legacy_narrative


class AcceptanceCampaignTests(unittest.TestCase):
    def test_quick_validation_gate_passes_without_writing(self):
        report = run_validation(quick=True, write=False)
        gates = report["gates"]
        self.assertTrue(gates["passed"], msg=gates)
        self.assertEqual(gates["lost_confirmed_transactions"], 0)
        self.assertEqual(gates["duplicate_application_effects"], 0)
        self.assertEqual(gates["unique_mapping_violations"], 0)
        self.assertEqual(gates["lease_generation_violations"], 0)
        self.assertEqual(gates["closed_timestamp_violations"], 0)
        self.assertEqual(gates["cross_generation_read_violations"], 0)
        self.assertLessEqual(gates["max_recovery_ms"], 3_000)
        self.assertTrue(gates["legacy_fault_reproduced"])
        self.assertGreaterEqual(gates["dangerous_attempts_rejected"], 6)

    def test_legacy_baseline_reproduces_all_narrative_symptoms(self):
        legacy = run_legacy_narrative()
        metrics = legacy["metrics"]
        self.assertGreater(legacy["violation_count"], 0)
        self.assertEqual(metrics["dual_lease_generations"], 1)
        self.assertEqual(metrics["duplicate_applications"], 1)
        self.assertEqual(metrics["cross_split_mixed_reads"], 1)
        self.assertEqual(metrics["acknowledged_rollbacks"], 1)
        self.assertEqual(metrics["stale_routes_accepted"], 1)


if __name__ == "__main__":
    unittest.main()
