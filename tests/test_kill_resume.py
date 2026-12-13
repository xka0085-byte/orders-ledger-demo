"""Run offline: python -m unittest discover -s tests -p 'test_kill_resume.py' -v."""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "kill_resume.py"
spec = importlib.util.spec_from_file_location("kill_resume", SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class KillResumeTest(unittest.TestCase):
    def test_real_worker_kill_timeout_and_readback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            events, rows, detail = module.run_scenario(root / "fixture.sqlite3", root / "markers", 0.05)
            self.assertEqual(rows, [
                ("order-1", 1, "COMMITTED", 1, 1),
                ("order-2", 1, "COMMITTED", 1, 1),
                ("order-3", 1, "COMMITTED", 1, 1),
            ])
            self.assertTrue(any("killed PID" in e for e in events), events)
            self.assertTrue(any("NEEDS_REVIEW" in e for e in events), events)
            self.assertTrue(any("additional dispatch = 0" in e for e in events), events)
            windows = {(w["order_id"], w["phase"]): w for w in detail["windows"]}
            expected = {
                ("order-1", "AFTER normal commit"): (1, "COMMITTED", False),
                ("order-2", "BEFORE kill; Orders append committed"): (1, "IN_FLIGHT", True),
                ("order-2", "AFTER kill; BEFORE recovery"): (1, "IN_FLIGHT", False),
                ("order-2", "AFTER recovery"): (1, "COMMITTED", False),
                ("order-3", "BEFORE caller timeout"): (0, "IN_FLIGHT", True),
                ("order-3", "AFTER caller timeout; BEFORE recovery"): (0, "IN_FLIGHT", True),
                ("order-3", "AFTER unresolved recovery; BEFORE release"): (0, "NEEDS_REVIEW", True),
                ("order-3", "AFTER release; BEFORE readback"): (1, "NEEDS_REVIEW", False),
                ("order-3", "AFTER readback; COMMITTED"): (1, "COMMITTED", False),
            }
            self.assertEqual(set(windows), set(expected))
            for key, (count, state, worker_alive) in expected.items():
                self.assertEqual(windows[key]["orders_rows"], count, key)
                self.assertEqual(windows[key]["ledger_state"], state, key)
                self.assertEqual(windows[key]["worker_alive"], worker_alive, key)
                self.assertEqual(windows[key]["last_attempt"], 1, key)
                self.assertEqual(windows[key]["dispatch_calls"], 1, key)
            killed = windows[("order-2", "AFTER kill; BEFORE recovery")]
            self.assertIsInstance(killed["worker_pid"], int)
            self.assertNotEqual(killed["worker_returncode"], 0)
            for order_id in module.ORDERS:
                self.assertGreaterEqual(detail["metrics"][order_id]["recovery_ms"], 0)
                self.assertEqual(detail["metrics"][order_id]["manual_steps"], 0)
            with module.SheetsFixture(root / "fixture.sqlite3").connect() as db:
                self.assertEqual(
                    [row[1] for row in db.execute("PRAGMA table_info(Orders)")],
                    ["order_id", "amount", "operation_key", "attempt_id", "written_at"],
                )
                self.assertEqual(
                    [row[1] for row in db.execute("PRAGMA table_info(Ledger)")],
                    ["order_id", "state", "last_attempt", "operation_key", "updated_at"],
                )
                self.assertEqual(db.execute("SELECT count(*) FROM Orders").fetchone()[0], 3)
                self.assertEqual(db.execute("SELECT count(*) FROM DispatchAudit").fetchone()[0], 3)
                self.assertEqual(db.execute("SELECT count(DISTINCT operation_key) FROM Orders").fetchone()[0], 3)

    def test_empty_readback_marks_needs_review_without_redispatch(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = module.SheetsFixture(Path(directory) / "fixture.sqlite3")
            with fixture.connect() as db:
                db.execute(
                    "INSERT INTO Ledger VALUES (?, ?, ?, ?, ?)",
                    ("order-3", "IN_FLIGHT", 1, "create:order-3", module.timestamp()),
                )
                db.execute("INSERT INTO DispatchAudit VALUES (?, ?)", ("order-3", 1))
            self.assertEqual(fixture.recover("order-3"), "UNRESOLVED_IN_FLIGHT")
            self.assertEqual(fixture.recover("order-3"), "UNRESOLVED_IN_FLIGHT")
            self.assertEqual(fixture.ledger("order-3"), ("NEEDS_REVIEW", 1))
            self.assertEqual(fixture.order_count("order-3"), 0)
            self.assertEqual(fixture.dispatch_count("order-3"), 1)
            with fixture.connect() as db:
                db.execute(
                    "INSERT INTO Orders VALUES (?, ?, ?, ?, ?)",
                    ("order-3", 100, "create:order-3", "attempt-1", module.timestamp()),
                )
            self.assertEqual(fixture.recover("order-3"), "FOUND_IN_ORDERS")
            self.assertEqual(fixture.ledger("order-3"), ("COMMITTED", 1))
            self.assertEqual(fixture.dispatch_count("order-3"), 1)

    def assert_recovery_needs_review(self, rows):
        """Assert mismatched destination evidence never becomes COMMITTED."""
        with tempfile.TemporaryDirectory() as directory:
            fixture = module.SheetsFixture(Path(directory) / "fixture.sqlite3")
            with fixture.connect() as db:
                db.execute(
                    "INSERT INTO Ledger VALUES (?, ?, ?, ?, ?)",
                    ("order-2", "IN_FLIGHT", 1, "create:order-2", module.timestamp()),
                )
                db.execute("INSERT INTO DispatchAudit VALUES (?, ?)", ("order-2", 1))
                for amount, attempt_id in rows:
                    db.execute(
                        "INSERT INTO Orders VALUES (?, ?, ?, ?, ?)",
                        ("order-2", amount, "create:order-2", attempt_id, module.timestamp()),
                    )
            before = fixture.dispatch_count("order-2")
            self.assertEqual(fixture.recover("order-2"), "NEEDS_REVIEW_CONTENT_MISMATCH")
            self.assertEqual(fixture.ledger("order-2"), ("NEEDS_REVIEW", 1))
            self.assertEqual(fixture.order_count("order-2"), len(rows))
            self.assertEqual(fixture.dispatch_count("order-2"), before)
            # A second recovery call must remain unresolved, never append or
            # hide the anomaly behind a COMMITTED state.
            self.assertEqual(fixture.recover("order-2"), "NEEDS_REVIEW_CONTENT_MISMATCH")
            self.assertEqual(fixture.dispatch_count("order-2"), before)

    def test_two_matching_rows_are_needs_review(self):
        self.assert_recovery_needs_review([(100, "attempt-1"), (100, "attempt-1")])

    def test_wrong_amount_is_needs_review(self):
        self.assert_recovery_needs_review([(200, "attempt-1")])

    def test_wrong_attempt_id_is_needs_review(self):
        self.assert_recovery_needs_review([(100, "attempt-2")])

    def test_command_line_prints_joined_summary(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "fixture.sqlite3"
            json_path = Path(directory) / "measurements.json"
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--db", str(db_path),
                 "--json-out", str(json_path)],
                capture_output=True, text=True, timeout=20,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            for order in module.ORDERS:
                self.assertIn(f"{order} | 1 | COMMITTED | 1 | 1", result.stdout)
            self.assertIn("killed PID", result.stdout)
            self.assertIn("additional dispatch = 0", result.stdout)
            self.assertIn("recovery_ms | manual_steps", result.stdout)
            self.assertTrue(db_path.exists())
            output = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(output["fixture_db"], str(db_path))
            self.assertEqual(len(output["windows"]), 9)
            self.assertEqual(len(output["summary"]), 3)
            for order_id in module.ORDERS:
                self.assertGreaterEqual(output["metrics"][order_id]["recovery_ms"], 0)
                self.assertEqual(output["metrics"][order_id]["manual_steps"], 0)


if __name__ == "__main__":
    unittest.main()
