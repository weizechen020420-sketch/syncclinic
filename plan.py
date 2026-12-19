"""Compare queue indexes on a fresh, synthetic, multi-tenant ticket table."""
import argparse
from contextlib import closing
import json
import sqlite3


INSERT = "INSERT INTO tickets VALUES (?, ?, ?, ?, ?)"
QUERY = """SELECT ticket_id, updated, version FROM tickets
WHERE tenant = ? AND state = ? AND updated <= ?
ORDER BY updated DESC, ticket_id DESC LIMIT ?"""
INDEXES = {
    "primary_only": None,
    "ordered": "tenant, state, updated DESC, ticket_id DESC",
    "covering": "tenant, state, updated DESC, ticket_id DESC, version",
}
QUEUES = {
    "busy": ("acme", "open", 1000000, 25),
    "small": ("org-05", "closed", 1000000, 25),
    "older": ("acme", "open", 85, 7),
    "empty": ("absent", "open", 1000000, 25),
}


def tickets(start, count):
    for i in range(start, start + count):
        slot = i % 20
        tenant = "acme" if slot < 10 else f"org-{slot - 10:02d}"
        # Tenants reuse local ticket IDs. Several updates share a time bucket.
        local_id = (i // 20) * 10 + slot if slot < 10 else i // 20
        state = "closed" if (i // 20 + slot) % 4 == 0 else "open"
        yield tenant, local_id, state, i // 100, i % 7 + 1


def reference(rows, params):
    tenant, state, cutoff, limit = params
    selected = [(ticket, updated, version)
                for org, ticket, label, updated, version in rows
                if (org, label) == (tenant, state) and updated <= cutoff]
    selected.sort(key=lambda r: (r[1], r[0]), reverse=True)
    return selected[:limit]


def measured(db, operation):
    """One progress callback per nominal SQLite VM instruction."""
    callbacks = 0

    def tick():
        nonlocal callbacks
        callbacks += 1
        return 0

    db.set_progress_handler(tick, 1)
    try:
        result = operation()
    finally:
        db.set_progress_handler(None, 0)
    return result, callbacks


def explain(db, params):
    details = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + QUERY, params)]
    words = " ".join(details).upper().split()
    return dict(details=details, covering_reported="COVERING" in words,
                scan_reported="SCAN" in words, search_reported="SEARCH" in words,
                temp_tree_reported="TEMP" in words and "B-TREE" in words)


def inspect_queue(db, params, expected):
    plan = explain(db, params)
    found, steps = measured(db, lambda: db.execute(QUERY, params).fetchall())
    if found != expected:
        raise ValueError("Ordered query differs from the independent reference")
    return dict(rows_returned=len(found), vm_callbacks=steps, **plan)


def variant(rows, extra, expected, columns):
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("PRAGMA page_size = 4096")
        db.execute("""CREATE TABLE tickets (
            tenant TEXT NOT NULL, ticket_id INTEGER NOT NULL, state TEXT NOT NULL,
            updated INTEGER NOT NULL, version INTEGER NOT NULL,
            PRIMARY KEY (tenant, ticket_id))""")
        if columns:
            db.execute(f"CREATE INDEX queue_idx ON tickets ({columns})")
        db.executemany(INSERT, rows)
        db.commit()
        pages = db.execute("PRAGMA page_count").fetchone()[0]
        size = db.execute("PRAGMA page_size").fetchone()[0]
        reads = {key: inspect_queue(db, params, expected[key])
                 for key, params in QUEUES.items()}
        db.execute("BEGIN")
        _, steps = measured(db, lambda: db.executemany(INSERT, extra))
        db.commit()
        count = db.execute("SELECT count(*) FROM tickets").fetchone()[0]
        if count != len(rows) + len(extra):
            raise ValueError("Insert batch did not reconcile")
        return dict(pages=pages, page_bytes=size, allocated_bytes=pages * size,
                    queues=reads, insert_vm_callbacks=steps)


def compare(count=12000):
    if type(count) is not int or not 100 <= count <= 19000:
        raise ValueError("Use 100 to 19000 initial tickets")
    rows = list(tickets(0, count))
    extra = list(tickets(count, 100))
    expected = {k: reference(rows, params) for k, params in QUEUES.items()}
    results = {k: variant(rows, extra, expected, cols) for k, cols in INDEXES.items()}
    return dict(sqlite=sqlite3.sqlite_version, initial_tickets=count,
                inserts=len(extra), ordered_results_verified=len(results) * len(QUEUES),
                query=QUERY, parameters=QUEUES, index_columns=INDEXES, results=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=12000)
    args = parser.parse_args()
    try:
        print(json.dumps(compare(args.rows), indent=2))
    except (ValueError, sqlite3.Error) as error:
        parser.error(str(error))
