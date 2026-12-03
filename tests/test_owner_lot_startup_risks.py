"""Persisted owner-lot risks must block entry across full gate passes and restart."""
from unittest.mock import patch

from tests.test_yesbank_nov22_e2e import ORDERS, SyntheticNov22Fixture


class OwnerLotStartupRisks(SyntheticNov22Fixture):
    def assert_saved_risk_blocks(self, field, value):
        parent = ORDERS[0]
        self.watcher.terminal_orders[parent][field] = value
        self.assertTrue(self.watcher._save())
        self.restart()
        ok, reason = self.gate_once()
        self.assertFalse(ok, reason)
        self.assertFalse(self.gate.is_accepting_entries)
        self.assertEqual(self.db.load_watcher_state()[1][parent][field], value)
        self.assert_ack_and_no_sell()

    def test_healthy_lot_with_journal_error(self):
        self.initial_green()
        self.assert_saved_risk_blocks("last_persistence_error", "unconfirmed commit")

    def test_healthy_lot_with_unclassified_readback_failure(self):
        self.initial_green()
        self.assert_saved_risk_blocks("owner_readback_failed", True)

    def test_healthy_lot_with_cancel_uncertainty(self):
        self.initial_green()
        self.assert_saved_risk_blocks("protection_cancel_uncertain", True)

    def test_recovering_lot_with_legacy_orphan_risk(self):
        self.initial_green()
        self.fail_broker()
        self.healthy_broker()
        self.assert_saved_risk_blocks("orphan_leg_risk", True)

    def test_healthy_lot_with_legacy_ambiguous_super_order(self):
        self.initial_green()
        self.assert_saved_risk_blocks("ambiguous_super_order", True)

    def test_recovering_lot_with_legacy_orphan_detection(self):
        self.initial_green()
        self.fail_broker()
        self.healthy_broker()
        self.assert_saved_risk_blocks("orphan_legs_detected", True)

    def test_post_supervision_readback_requires_exactly_one_matching_parent(self):
        self.initial_green()
        parent, sibling = ORDERS
        original = self.watcher.check_once
        pending, terminal = self.db.load_watcher_state()
        cases = {
            "missing": (pending, {sibling: terminal[sibling]}),
            "pending_only": ({parent: terminal[parent]}, {sibling: terminal[sibling]}),
            "wrong_quantity": (pending, {**terminal, parent: {**terminal[parent], "confirmed_position_open_qty": 2}}),
            "wrong_account": (pending, {**terminal, parent: {**terminal[parent], "account_id": "DIFFERENT"}}),
            "wrong_security": (pending, {**terminal, parent: {**terminal[parent], "security_id": "OTHER"}}),
            "empty": (pending, {**terminal, parent: {}}),
            "wrong_parent": (pending, {**terminal, parent: terminal[sibling]}),
            "duplicate": ({**pending, parent: terminal[parent]}, terminal),
        }
        for name, readback in cases.items():
            with self.subTest(case=name):
                # Let supervision persist and verify its own real SQLite data.
                # Inject the inconsistent result on the gate's ensuing read.
                with patch.object(self.db, "load_watcher_state", wraps=self.db.load_watcher_state) as read:
                    def check_then_inject():
                        original()
                        read.return_value = readback

                    with patch.object(self.watcher, "check_once", side_effect=check_then_inject):
                        ok, reason = self.gate_once()
                self.assertFalse(ok, reason)
                self.assertIn("durable watcher parent missing or ambiguous", reason)
                self.assertFalse(self.gate.is_accepting_entries)
