"""A verified quote/holdings read cannot attest an unrelated SQLite write."""
from unittest.mock import patch

from tests.test_yesbank_nov22_e2e import SyntheticNov22Fixture, ORDERS


class WatcherFlagPolicyReadbackTests(SyntheticNov22Fixture):
    def test_healthy_broker_does_not_clear_a_durable_persistence_failure(self):
        self.initial_green()
        self.fail_broker()
        self.healthy_broker()
        record = self.watcher.terminal_orders[ORDERS[0]]
        record["last_persistence_error"] = "unconfirmed journal commit"
        record["owner_readback_failed"] = True
        self.assertTrue(self.watcher._save())
        self.restart()
        self.gate_once()
        self.assertFalse(self.gate.is_accepting_entries)
        self.restart()
        recovered = self.watcher.terminal_orders[ORDERS[0]]
        self.assertTrue(recovered["owner_readback_failed"])
        self.assertEqual(recovered["last_persistence_error"], "unconfirmed journal commit")
        self.assertTrue(recovered["reconciliation_required"])
        self.assert_ack_and_no_sell()

    def test_retry_attributed_watcher_failure_after_restart(self):
        self.initial_green()
        self.fail_broker()
        self.healthy_broker()
        with patch.object(self.watcher, "_verify_recovery_saved", return_value=False):
            ok, reason = self.gate_once()
        self.assertFalse(ok, reason)
        self.restart()
        ok, reason = self.gate_once()
        self.assertTrue(ok, reason)
        self.assertTrue(self.gate.is_accepting_entries)
        self.assertTrue(self.watcher._verify_recovery_saved(ORDERS))
        for parent in ORDERS:
            self.assertNotIn("owner_recovery_write_retry", self.watcher.terminal_orders[parent])
        self.assert_ack_and_no_sell()
