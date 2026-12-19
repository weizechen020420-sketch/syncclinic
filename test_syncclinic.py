from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from local_api import TicketAPI, target, ticket
from replicator import (Interrupted, Ledger, Response, StopSync, advance,
                        backoff_ms, parse_page)
from syncclinic import HERE, document, dump, main, reference, run


def page(*rows, following=None):
    return json.dumps({"tickets": list(rows), "next": following}).encode()


class Fixture(unittest.TestCase):
    def setUp(self):
        td = TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.path = Path(td.name) / "tickets.sqlite"


class Integration(Fixture):
    def test_saved_artifact(self):
        self.assertEqual(dump(document()).encode(), (HERE / "cases.json").read_bytes())

    def test_clean_import(self):
        result = run("clean", self.path)
        self.assertEqual(result["records"], reference("clean"))
        self.assertEqual(result["inserted"], 9)
        self.assertEqual(result["requests"], 3)
        self.assertTrue(result["verified"])

    def test_throttle_retry_schedule(self):
        result = run("throttle", self.path)
        self.assertEqual([e["status"] for e in result["events"]], [200, 429, 429, 200, 200])
        self.assertEqual([e["wait_ms"] for e in result["events"]], [0, 1000, 500, 0, 0])
        self.assertEqual(result["stored"], 9)
        self.assertEqual(result["requests"], 5)
        self.assertEqual(result["retries"], 2)
        self.assertEqual(result["wait_ms"], 1500)

    def test_interrupted_page_is_fetched_again(self):
        result = run("restart", self.path)
        self.assertEqual([e["kind"] for e in result["events"]],
                         ["commit", "retry", "rollback", "resume", "commit", "commit"])
        self.assertEqual([e["stored"] for e in result["events"]], [3, 3, 3, 3, 6, 9])
        self.assertEqual([e["checkpoint"] for e in result["events"]],
                         ["p2", "p2", "p2", "p2", "p3", None])
        self.assertEqual(result["restarts"], 1)
        self.assertEqual(result["requests"], 5)
        self.assertEqual(result["records"], reference("clean"))
        self.assertEqual(result["received"], 9)

    def test_updates_preserve_newest_version(self):
        result = run("updates", self.path)
        self.assertEqual([result[k] for k in ("received", "inserted", "updated", "ignored")],
                         [9, 6, 1, 2])
        self.assertEqual(result["records"], reference("updates"))
        self.assertEqual(result["records"][0], dict(id="T01", state="closed", version=2))

    def test_cycle_keeps_only_first_three_tickets(self):
        result = run("cycle", self.path)
        self.assertFalse(result["verified"])
        self.assertEqual(result["checkpoint"], "p2")
        self.assertEqual(result["records"], reference("cycle")[:3])
        self.assertEqual(result["pages"], 1)
        self.assertEqual(result["events"][-1]["kind"], "stop")

    def test_corrected_source_can_resume_after_a_stop(self):
        run("cycle", self.path)
        result = run("clean", self.path)
        self.assertEqual(result["requests"], 2)
        self.assertEqual(result["records"], reference("clean"))
        self.assertEqual(result["pages"], 3)

    def test_second_run_on_complete_db_needs_no_http(self):
        first = run("clean", self.path)
        second = run("clean", self.path)
        self.assertEqual(second["requests"], 0)
        self.assertEqual(second["records"], first["records"])
        self.assertEqual(second["inserted"], first["inserted"])

    def test_live_http_path_and_retry_header(self):
        service = TicketAPI("throttle")
        self.assertEqual(service.get("p2"), Response(429, b"{}", "1"))
        self.assertEqual(service.get("p2"), Response(429, b"{}"))
        self.assertEqual(service.get("p2").status, 200)
        self.assertEqual(service.paths, [target("p2")] * 3)

    def test_cli_preserves_existing_output(self):
        self.path.write_bytes(b"original content")
        with redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--case", "clean", "--store", str(self.path)]), 2)
        self.assertEqual(self.path.read_bytes(), b"original content")

    def test_cli_exposes_safe_stop(self):
        output = io.StringIO()
        with redirect_stdout(output):
            status = main(["--case", "cycle", "--store", str(self.path)])
        self.assertEqual(status, 1)
        self.assertEqual(json.loads(output.getvalue())["decision"], "STOPPED")
        conn = sqlite3.connect(self.path)
        self.addCleanup(conn.close)
        self.assertEqual(conn.execute("SELECT cursor FROM position").fetchone(), ("p2",))
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM tickets").fetchone(), (3,))


class Transactions(Fixture):
    def setUp(self):
        super().setUp()
        self.ledger = Ledger(self.path)
        self.addCleanup(self.ledger.close)
        self.events, self.delays = [], []

    def fetch(self, get):
        advance(self.ledger, get, lambda *args: self.events.append(args), self.delays.append)

    def test_rollback_survives_reopen(self):
        with self.assertRaises(Interrupted):
            self.ledger.commit("start", page(ticket(1), ticket(2), following="p2"), True)
        self.ledger.close()
        reopened = Ledger(self.path)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.records(), [])
        self.assertEqual(reopened.cursor, "start")
        self.assertEqual(reopened.counts()["pages"], 0)

    def test_stale_writer_cannot_advance_cursor(self):
        stale = Ledger(self.path)
        self.addCleanup(stale.close)
        old = stale.cursor
        self.ledger.commit("start", page(ticket(1), following="p2"))
        with self.assertRaisesRegex(StopSync, "Checkpoint changed"):
            stale.commit(old, page(ticket(2)))
        self.assertEqual(stale.records(), [ticket(1)])
        self.assertEqual(stale.cursor, "p2")

    def test_conflict_rolls_back_earlier_insert_on_same_page(self):
        self.ledger.commit("start", page(ticket(1), following="p2"))
        with self.assertRaisesRegex(StopSync, "Conflicting"):
            self.ledger.commit("p2", page(ticket(2), ticket(1, 1, "closed")))
        self.assertEqual(self.ledger.records(), [ticket(1)])
        self.assertEqual(self.ledger.cursor, "p2")
        self.assertEqual(self.ledger.counts()["received"], 1)

    def test_self_loop_rejected(self):
        with self.assertRaisesRegex(StopSync, "cycle"):
            self.ledger.commit("start", page(ticket(1), following="start"))
        self.assertEqual(self.ledger.records(), [])

    def test_unbounded_unique_cursors_stop_at_limit(self):
        for i in range(100):
            self.ledger.commit(self.ledger.cursor, page(ticket(1), following="c" + str(i)))
        with self.assertRaisesRegex(StopSync, "Page limit"):
            self.ledger.commit("c99", page(ticket(2)))
        self.assertEqual(self.ledger.records(), [ticket(1)])
        self.assertEqual(self.ledger.counts()["pages"], 100)

    def test_transient_errors_share_budget(self):
        statuses = iter([429, 503, 429])
        with self.assertRaisesRegex(StopSync, "two retries"):
            self.fetch(lambda _: Response(next(statuses), b"{}"))
        self.assertEqual(self.delays, [250, 500])
        self.assertEqual(self.events[-1][0], "stop")
        self.assertEqual(self.ledger.cursor, "start")

    def test_redirect_and_other_statuses_do_not_retry(self):
        for status in [204, 301, 307, 400, 401, 404, 500]:
            with self.subTest(status=status), self.assertRaises(StopSync):
                self.fetch(lambda _: Response(status, b"{}"))
        self.assertEqual(self.delays, [])
        self.assertEqual(self.ledger.records(), [])

    def test_malformed_page_is_reported_without_writes(self):
        with self.assertRaises(StopSync):
            self.fetch(lambda _: Response(200, b"bad json"))
        self.assertEqual(self.events[-1][0], "stop")
        self.assertEqual(self.ledger.cursor, "start")


class InputContract(unittest.TestCase):
    def test_retry_hints(self):
        self.assertEqual(backoff_ms(1, "0"), 500)
        self.assertEqual(backoff_ms(0, "30"), 30000)
        for hint in ["-1", "31", "1.1", "tomorrow", "1" * 5000, ""]:
            with self.subTest(hint=hint[:12]), self.assertRaises(StopSync):
                backoff_ms(0, hint)

    def test_duplicate_keys_fail(self):
        with self.assertRaisesRegex(StopSync, "Duplicate"):
            parse_page(b'{"tickets":[],"next":"p2","next":null}')

    def test_schema_drift(self):
        invalid = [dict(ticket(1), extra=True), {"id": "T02"}, ticket(1, True),
                   ticket(1, 3.0), ticket(1, 0), ticket(1, 2**63), ticket(1, 1, "lost"),
                   dict(ticket(1), id=3), dict(ticket(1), id="T002"), None]
        for row in invalid:
            with self.subTest(row=row), self.assertRaises(StopSync):
                parse_page(page(ticket(1), row))

    def test_limits_and_malformed_payloads(self):
        for raw in [b"\xff", b"[", b"[]", b" " * 65537, page(),
                    page(*([ticket(1)] * 101)), b"{}"]:
            with self.subTest(size=len(raw)), self.assertRaises(StopSync):
                parse_page(raw)

    def test_next_is_an_opaque_token(self):
        for invalid in ["", True, [], "/v1/tickets", "a" * 33, "a&b", "q=1"]:
            with self.subTest(invalid=invalid), self.assertRaises(StopSync):
                parse_page(page(ticket(1), following=invalid))


class Handoff(Fixture):
    def audit(self):
        connection = sqlite3.connect(self.path)
        self.addCleanup(connection.close)
        return connection.execute((HERE / "audit.sql").read_text(encoding="utf-8")).fetchone()

    def test_repair_keeps_the_first_page(self):
        output = io.StringIO()
        with redirect_stdout(output):
            rc = main(["--case", "cycle", "--repair", "--store", str(self.path)])
        self.assertEqual(rc, 0)
        both = json.loads(output.getvalue())
        self.assertEqual(both["before"]["checkpoint"], "p2")
        self.assertEqual([e["cursor"] for e in both["after"]["events"]], ["p2", "p3"])
        self.assertEqual(self.audit(), (None, 3, 9, 9, 0, 0, 9, 3, "BALANCED"))

    def test_audit_distinguishes_updates_from_new_keys(self):
        run("updates", self.path)
        self.assertEqual(self.audit(), (None, 3, 9, 6, 1, 2, 6, 3, "BALANCED"))

    def test_audit_does_not_clear_an_unfinished_sync(self):
        run("cycle", self.path)
        self.assertEqual(self.audit(), ("p2", 1, 3, 3, 0, 0, 3, 1, "INCOMPLETE"))

    def test_audit_catches_dropped_ticket(self):
        run("clean", self.path)
        conn = sqlite3.connect(self.path)
        self.addCleanup(conn.close)
        with conn:
            conn.execute("DELETE FROM tickets WHERE id='T03'")
        self.assertEqual(self.audit()[-1], "COUNT_MISMATCH")

    def test_audit_catches_bad_checkpoint(self):
        run("clean", self.path)
        conn = sqlite3.connect(self.path)
        self.addCleanup(conn.close)
        with conn:
            conn.execute("UPDATE position SET cursor='start'")
        self.assertEqual(self.audit()[-1], "REPEATED_CHECKPOINT")
