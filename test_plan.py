import sqlite3
import unittest
from contextlib import closing

import plan


class QueuePlanTests(unittest.TestCase):
    def test_reused_ids_are_scoped(self):
        rows = list(plan.tickets(0, 101))
        self.assertEqual(len(set((r[0], r[1]) for r in rows)), 101)
        self.assertEqual(sum(r[1] == 0 for r in rows), 11)
        self.assertEqual(plan.reference(rows[:20], ("org-00", "open", 0, 1)), [(0, 0, 4)])

    def test_tie_order_and_inclusive_cutoff(self):
        rows = [("a", 3, "open", 10, 9), ("a", 4, "open", 10, 1),
                ("a", 5, "open", 11, 1), ("b", 6, "open", 10, 1),
                ("a", 7, "closed", 10, 1), ("a", 8, "open", 9, 1)]
        self.assertEqual(plan.reference(rows, ("a", "open", 10, 2)),
                         [(4, 10, 1), (3, 10, 9)])

    def test_plans_and_oracle(self):
        report = plan.compare(2400)
        self.assertEqual(report["ordered_results_verified"], 12)
        self.assertEqual(report["inserts"], 100)
        for run in report["results"].values():
            self.assertEqual(run["allocated_bytes"], run["pages"] * run["page_bytes"])
            self.assertGreater(run["insert_vm_callbacks"], 0)
            for case, n in {"busy": 25, "small": 25, "older": 7, "empty": 0}.items():
                read = run["queues"][case]
                self.assertEqual(read["rows_returned"], n)
                self.assertTrue(read["details"])
                self.assertGreater(read["vm_callbacks"], 0)

    def test_incorrect_result_blocks_measurement(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE tickets(tenant,ticket_id,state,updated,version)")
            with self.assertRaisesRegex(ValueError, "reference"):
                plan.inspect_queue(db, plan.QUEUES["empty"], [(1, 1, 1)])

    def test_errors_leave_connection_usable(self):
        with closing(sqlite3.connect(":memory:")) as db:
            with self.assertRaises(sqlite3.OperationalError):
                plan.measured(db, lambda: db.execute("SELECT * FROM missing"))
            self.assertEqual(db.execute("SELECT 1").fetchone(), (1,))

    def test_arbitrary_batch_boundary(self):
        r = plan.compare(139)
        for v in r["results"].values():
            self.assertEqual(v["queues"]["small"]["rows_returned"], 2)

    def test_limit(self):
        for n in (99, 19001, 1000.0, False):
            with self.subTest(n=n), self.assertRaises(ValueError):
                plan.compare(n)


if __name__ == "__main__":
    unittest.main()
