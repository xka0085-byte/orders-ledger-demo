"""Offline, standard-library demonstration of a two-tab Orders/Ledger recovery protocol.

Run from the repository root:
    python scripts/kill_resume.py --db demo.sqlite3

Orders and Ledger are SQLite stand-ins for two Sheets tabs. DispatchAudit is
local instrumentation only; it is not a third business tab or an external call.
The worker is a real child process. Marker files only coordinate the controlled
pause and are never used to decide whether an order exists on recovery.
"""
from __future__ import annotations

import argparse
import json
from contextlib import contextmanager
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def operation_key(order_id: str):
    return f"create:{order_id}"


ORDERS = ("order-1", "order-2", "order-3")


class SheetsFixture:
    """SQLite-backed stand-in for two independently committed Sheets tabs."""

    def __init__(self, database: Path):
        self.database = Path(database).resolve()
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS Orders (
                    order_id TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    operation_key TEXT NOT NULL,
                    attempt_id TEXT NOT NULL,
                    written_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS Ledger (
                    order_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    last_attempt INTEGER NOT NULL,
                    operation_key TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS DispatchAudit (
                    order_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    PRIMARY KEY (order_id, attempt)
                );
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.database, timeout=5)
        try:
            with db:
                yield db
        finally:
            db.close()

    def order_count(self, order_id: str) -> int:
        with self.connect() as db:
            return db.execute(
                "SELECT count(*) FROM Orders WHERE order_id = ?", (order_id,)
            ).fetchone()[0]

    def ledger(self, order_id: str) -> tuple[str, int] | None:
        with self.connect() as db:
            return db.execute(
                "SELECT state, last_attempt FROM Ledger WHERE order_id = ?",
                (order_id,),
            ).fetchone()

    def dispatch_count(self, order_id: str) -> int:
        with self.connect() as db:
            return db.execute(
                "SELECT count(*) FROM DispatchAudit WHERE order_id = ?",
                (order_id,),
            ).fetchone()[0]

    def start_dispatch(self, order_id: str, pause: str, ready: Path, release: Path):
        """Persist IN_FLIGHT and attempt before starting the separate worker."""
        assert pause in ("none", "after_append", "before_append")
        with self.connect() as db:
            existing = db.execute(
                "SELECT state, last_attempt FROM Ledger WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            if existing is not None:
                raise ValueError(f"dispatch already recorded for {order_id}: {existing}")
            db.execute(
                "INSERT INTO Ledger(order_id, state, last_attempt, operation_key, updated_at) VALUES (?, 'IN_FLIGHT', 1, ?, ?)",
                (order_id, operation_key(order_id), timestamp()),
            )
            db.execute(
                "INSERT INTO DispatchAudit(order_id, attempt) VALUES (?, 1)",
                (order_id,),
            )
        return subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "--worker", "--db",
             str(self.database), "--order", order_id, "--pause", pause,
             "--ready", str(ready), "--release", str(release)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )

    def recover(self, order_id: str) -> str:
        """Reconcile one exact destination row; ambiguous contents require review.

        A nonempty lookup alone never proves which attempt wrote the row. The
        stable operation key, expected amount, and original attempt must agree
        with the ledger before promoting it to COMMITTED. This local fixture
        knows the synthetic order amount (100); a real integration must obtain
        the expected business amount from its durable input, not a retry body.
        """
        with self.connect() as db:
            ledger = db.execute(
                "SELECT state, last_attempt, operation_key FROM Ledger WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            if ledger is None:
                raise ValueError(f"no ledger row for {order_id}")
            rows = db.execute(
                "SELECT order_id, amount, operation_key, attempt_id "
                "FROM Orders WHERE order_id = ?", (order_id,)
            ).fetchall()
            if rows:
                correct = len(rows) == 1 and rows[0] == (
                    order_id, 100, ledger[2], f"attempt-{ledger[1]}"
                ) and ledger[2] == operation_key(order_id)
                db.execute(
                    "UPDATE Ledger SET state = ?, updated_at = ? WHERE order_id = ?",
                    ("COMMITTED" if correct else "NEEDS_REVIEW", timestamp(), order_id),
                )
                return "FOUND_IN_ORDERS" if correct else "NEEDS_REVIEW_CONTENT_MISMATCH"
            if ledger[0] in ("IN_FLIGHT", "NEEDS_REVIEW"):
                db.execute(
                    "UPDATE Ledger SET state = 'NEEDS_REVIEW', updated_at = ? WHERE order_id = ?",
                    (timestamp(), order_id),
                )
                return "UNRESOLVED_IN_FLIGHT"
            return "NO_ORDER"

    def window(self, order_id: str, phase: str, worker: subprocess.Popen | None = None):
        """Read both tabs and dispatch count at a named observation point."""
        with self.connect() as db:
            orders_rows = db.execute(
                "SELECT count(*) FROM Orders WHERE order_id = ?", (order_id,)
            ).fetchone()[0]
            ledger_row = db.execute(
                "SELECT state, last_attempt FROM Ledger WHERE order_id = ?", (order_id,)
            ).fetchone()
            dispatch_calls = db.execute(
                "SELECT count(*) FROM DispatchAudit WHERE order_id = ?", (order_id,)
            ).fetchone()[0]
        return {
            "order_id": order_id, "phase": phase, "orders_rows": orders_rows,
            "ledger_state": ledger_row[0] if ledger_row else "MISSING",
            "last_attempt": ledger_row[1] if ledger_row else 0,
            "dispatch_calls": dispatch_calls,
            "worker_pid": worker.pid if worker else None,
            "worker_alive": worker.poll() is None if worker else None,
            "worker_returncode": worker.returncode if worker else None,
        }

    def snapshot(self):
        return [
            (order_id, self.order_count(order_id), *(self.ledger(order_id) or ("MISSING", 0)),
             self.dispatch_count(order_id))
            for order_id in ORDERS
        ]


def _worker(database: Path, order_id: str, pause: str, ready: Path, release: Path):
    fixture = SheetsFixture(database)
    if pause == "before_append":
        ready.touch()
        _wait_for(release, timeout=10)
    # Separate commits deliberately expose the Orders-then-Ledger crash window.
    with fixture.connect() as db:
        if db.execute("SELECT 1 FROM Orders WHERE order_id = ?", (order_id,)).fetchone():
            raise RuntimeError(f"duplicate write attempted: {order_id}")
        db.execute(
            "INSERT INTO Orders(order_id, amount, operation_key, attempt_id, written_at) VALUES (?, ?, ?, ?, ?)",
            (order_id, 100, operation_key(order_id), "attempt-1", timestamp()),
        )
    if pause == "after_append":
        ready.touch()
        _wait_for(release, timeout=10)
    if pause == "before_append":
        # The timed-out request has returned; the reconciler performs readback.
        return
    with fixture.connect() as db:
        db.execute(
            "UPDATE Ledger SET state = 'COMMITTED', updated_at = ? WHERE order_id = ?",
            (timestamp(), order_id),
        )


def _wait_for(path: Path, timeout: float):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.01)
    raise TimeoutError(f"waited for marker {path}")


def _wait_ready(path: Path, process: subprocess.Popen, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            assert process.poll() is None, "worker exited before pause"
            return
        if process.poll() is not None:
            raise RuntimeError(f"worker exited before pause: {process.stderr.read()!r}")
        time.sleep(0.01)
    raise TimeoutError(f"worker did not reach pause: {path}")


def _wait_ok(process: subprocess.Popen, timeout=5):
    _, error = process.communicate(timeout=timeout)
    if process.returncode:
        raise RuntimeError(f"worker failed ({process.returncode}): {error.decode(errors='replace')}")


def run_scenario(database: Path, marker_dir: Path, request_timeout=0.1):
    fixture = SheetsFixture(database)
    marker_dir = Path(marker_dir)
    marker_dir.mkdir(parents=True, exist_ok=True)
    events = []
    windows = []
    metrics = {
        order_id: {"recovery_ms": 0.0, "manual_steps": 0}
        for order_id in ORDERS
    }

    def record(order_id, phase, worker=None):
        window = fixture.window(order_id, phase, worker)
        windows.append(window)
        events.append(
            f"{order_id} {phase}: Orders={window['orders_rows']} "
            f"Ledger={window['ledger_state']} last_attempt={window['last_attempt']} "
            f"dispatch={window['dispatch_calls']} worker_alive={window['worker_alive']}"
        )

    # Order 1: normal request and two committed tab updates.
    first = fixture.start_dispatch("order-1", "none", marker_dir / "one.ready", marker_dir / "one.release")
    _wait_ok(first)
    record("order-1", "AFTER normal commit", first)
    events.append("order-1: normal dispatch and commit")

    # Order 2: verify the Orders append is committed, then kill the actual child.
    second = fixture.start_dispatch("order-2", "after_append", marker_dir / "two.ready", marker_dir / "two.release")
    try:
        _wait_ready(marker_dir / "two.ready", second)
        assert fixture.order_count("order-2") == 1
        assert fixture.ledger("order-2") == ("IN_FLIGHT", 1)
        record("order-2", "BEFORE kill; Orders append committed", second)
        second.kill()
        second.wait(timeout=5)
        assert second.returncode != 0
        record("order-2", "AFTER kill; BEFORE recovery", second)
        events.append(f"order-2: killed PID {second.pid} after Orders commit, before Ledger commit")
        before = fixture.dispatch_count("order-2")
        recovery_start = time.perf_counter_ns()
        assert fixture.recover("order-2") == "FOUND_IN_ORDERS"
        metrics["order-2"]["recovery_ms"] = (time.perf_counter_ns() - recovery_start) / 1_000_000
        assert fixture.dispatch_count("order-2") == before
        record("order-2", "AFTER recovery", second)
        events.append("order-2: recovery read Orders; dispatch delta = 0")
    finally:
        if second.poll() is None:
            second.kill()
            second.wait(timeout=5)
        second.stderr.close()

    # Order 3: first request stays alive through a caller timeout and recovery.
    third = fixture.start_dispatch("order-3", "before_append", marker_dir / "three.ready", marker_dir / "three.release")
    try:
        _wait_ready(marker_dir / "three.ready", third)
        assert fixture.order_count("order-3") == 0
        assert fixture.ledger("order-3") == ("IN_FLIGHT", 1)
        record("order-3", "BEFORE caller timeout", third)
        try:
            third.wait(timeout=request_timeout)
        except subprocess.TimeoutExpired:
            pass  # Caller timed out; the request worker remains alive.
        else:
            raise AssertionError("held request finished before caller timeout")
        assert third.poll() is None
        record("order-3", "AFTER caller timeout; BEFORE recovery", third)
        events.append("order-3: caller timeout; initial request still in flight; Orders query empty")
        before = fixture.dispatch_count("order-3")
        recovery_start = time.perf_counter_ns()
        assert fixture.recover("order-3") == "UNRESOLVED_IN_FLIGHT"
        metrics["order-3"]["recovery_ms"] = (time.perf_counter_ns() - recovery_start) / 1_000_000
        assert fixture.ledger("order-3") == ("NEEDS_REVIEW", 1)
        assert fixture.dispatch_count("order-3") == before
        assert fixture.order_count("order-3") == 0
        record("order-3", "AFTER unresolved recovery; BEFORE release", third)
        events.append("order-3: recovery saw IN_FLIGHT, marked NEEDS_REVIEW; additional dispatch = 0")
        (marker_dir / "three.release").touch()
        _wait_ok(third)
        record("order-3", "AFTER release; BEFORE readback", third)
        readback_start = time.perf_counter_ns()
        assert fixture.recover("order-3") == "FOUND_IN_ORDERS"
        metrics["order-3"]["recovery_ms"] += (time.perf_counter_ns() - readback_start) / 1_000_000
        record("order-3", "AFTER readback; COMMITTED", third)
        events.append("order-3: released original request; exactly one Orders commit")
    finally:
        if third.poll() is None:
            third.kill()
            third.wait(timeout=5)
        third.stderr.close()

    assert fixture.snapshot() == [
        ("order-1", 1, "COMMITTED", 1, 1),
        ("order-2", 1, "COMMITTED", 1, 1),
        ("order-3", 1, "COMMITTED", 1, 1),
    ]
    return events, fixture.snapshot(), {
        "windows": windows,
        "metrics": metrics,
        "metric_definitions": {
            "recovery_ms": "elapsed wall-clock milliseconds inside recovery readback calls; order-3 sums the unresolved and final readback calls, excluding request wait",
            "manual_steps": "manual actions by a human during this fully scripted run; marker release is scripted, so zero for every order",
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, help="SQLite fixture path; defaults to temporary database")
    parser.add_argument("--json-out", type=Path, help="optional structured event and metric output")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--order", help=argparse.SUPPRESS)
    parser.add_argument("--pause", default="none", help=argparse.SUPPRESS)
    parser.add_argument("--ready", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--release", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        _worker(args.db, args.order, args.pause, args.ready, args.release)
        return
    with tempfile.TemporaryDirectory(prefix="kill-resume-") as folder:
        db_path = args.db or Path(folder) / "sheets.sqlite3"
        events, summary, detail = run_scenario(db_path, Path(folder) / "markers")
        for event in events:
            print(event)
        print("order_id | Orders rows | Ledger state | Ledger last_attempt | dispatch calls | recovery_ms | manual_steps")
        for order_id, count, state, attempt, dispatches in summary:
            metric = detail["metrics"][order_id]
            print(f"{order_id} | {count} | {state} | {attempt} | {dispatches} | "
                  f"{metric['recovery_ms']:.3f} | {metric['manual_steps']}")
        print(f"SQLite fixture: {db_path if args.db else 'temporary (removed after run)'}")
        if args.json_out:
            output = args.json_out.resolve()
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps({
                "fixture_db": str(db_path) if args.db else None,
                "events": events, "windows": detail["windows"],
                "metrics": detail["metrics"],
                "metric_definitions": detail["metric_definitions"],
                "summary": [dict(order_id=order_id, orders_rows=count,
                                 ledger_state=state, last_attempt=attempt,
                                 dispatch_calls=dispatches)
                            for order_id, count, state, attempt, dispatches in summary],
            }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            print(f"JSON output: {output}")


if __name__ == "__main__":
    main()
