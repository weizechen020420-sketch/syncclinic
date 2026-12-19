"""Single-writer, forward-only page sync with a durable SQLite checkpoint."""
import json
import re
import sqlite3
from typing import NamedTuple, Optional


class StopSync(ValueError):
    """The source contract or retry budget prevents safe progress."""


class Interrupted(RuntimeError):
    """An injected failure between ticket writes and checkpoint advancement."""


class Response(NamedTuple):
    status: int
    body: bytes
    retry_after: Optional[str] = None


def backoff_ms(attempt, hint):
    """Retry attempts are zero-indexed. Never shorten a server delay."""
    if not 0 <= attempt < 2:
        raise StopSync("Transient error persisted after two retries.")
    delay = 250 * (2 ** attempt)
    if hint is not None:
        if not re.fullmatch(r"[0-9]{1,2}", hint) or int(hint) > 30:
            raise StopSync("Retry-After is outside the supported 0–30 second range.")
        delay = max(delay, 1000 * int(hint))
    return delay


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise StopSync("Duplicate JSON key.")
        result[key] = value
    return result


def parse_page(raw):
    if len(raw) > 65536:
        raise StopSync("Response exceeds 64 KiB.")
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
    except StopSync:
        raise
    except (ValueError, RecursionError) as exc:
        raise StopSync("Malformed page.") from exc
    if type(data) is not dict or set(data) != {"tickets", "next"}:
        raise StopSync("Expected tickets and next.")
    rows, following = data["tickets"], data["next"]
    if following is not None and (not isinstance(following, str)
                                  or not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", following)):
        raise StopSync("Invalid next cursor.")
    if type(rows) is not list or not 1 <= len(rows) <= 100:
        raise StopSync("Expected 1–100 tickets.")
    for row in rows:
        if (type(row) is not dict or set(row) != {"id", "version", "state"}
                or type(row["id"]) is not str or not re.fullmatch(r"T[0-9]{2}", row["id"])
                or type(row["version"]) is not int or not 1 <= row["version"] <= 2**63 - 1
                or row["state"] not in ("open", "closed")):
            raise StopSync("Invalid ticket.")
    return rows, following


SCHEMA = """
CREATE TABLE IF NOT EXISTS tickets (
    id TEXT PRIMARY KEY, version INTEGER NOT NULL, state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pages (
    cursor TEXT PRIMARY KEY, inserted INTEGER NOT NULL,
    updated INTEGER NOT NULL, ignored INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS position (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), cursor TEXT
);
INSERT OR IGNORE INTO position VALUES (1, 'start');
"""


class Ledger:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        try:
            self.db.executescript(SCHEMA)
        except Exception:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    @property
    def cursor(self):
        return self.db.execute("SELECT cursor FROM position").fetchone()[0]

    def records(self):
        return [dict(id=key, version=v, state=s) for key, v, s in
                self.db.execute("SELECT id, version, state FROM tickets ORDER BY id")]

    def counts(self):
        pages, ins, upd, ign = self.db.execute(
            "SELECT COUNT(*), TOTAL(inserted), TOTAL(updated), TOTAL(ignored) FROM pages"
        ).fetchone()
        return dict(pages=pages, inserted=int(ins), updated=int(upd), ignored=int(ign),
                    received=int(ins + upd + ign))

    def _apply(self, row):
        old = self.db.execute("SELECT version, state FROM tickets WHERE id=?",
                              (row["id"],)).fetchone()
        if old is None:
            self.db.execute("INSERT INTO tickets VALUES (:id, :version, :state)", row)
            return "inserted"
        if old[0] == row["version"] and old[1] != row["state"]:
            raise StopSync("Conflicting states for the current ticket version.")
        if old[0] >= row["version"]:
            return "ignored"
        self.db.execute("UPDATE tickets SET version=:version, state=:state WHERE id=:id", row)
        return "updated"

    def commit(self, cursor, raw, interrupt=False):
        rows, following = parse_page(raw)
        counts = dict(inserted=0, updated=0, ignored=0)
        # Readers can see the previous page or the complete next page only.
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if cursor is None or self.cursor != cursor:
                raise StopSync("Checkpoint changed before commit.")
            if following == cursor or self.db.execute(
                    "SELECT 1 FROM pages WHERE cursor=?", (following,)).fetchone():
                raise StopSync("Cursor cycle detected. Rejected this page before writing.")
            if self.db.execute("SELECT COUNT(*) FROM pages").fetchone()[0] >= 100:
                raise StopSync("Page limit reached.")
            for row in rows:
                counts[self._apply(row)] += 1
            self.db.execute(
                "INSERT INTO pages VALUES (:cursor,:inserted,:updated,:ignored)",
                dict(cursor=cursor, **counts))
            if interrupt:
                raise Interrupted("Interrupted before checkpoint. Rolled back all page writes.")
            self.db.execute("UPDATE position SET cursor=?", (following,))
        return counts


def advance(ledger, get, emit, sleep_ms, interrupt=False):
    """Fetch and commit one page. The caller owns the ledger and the clock."""
    cursor = ledger.cursor
    if cursor is None:
        return
    attempt = 0
    while True:
        response = get(cursor)
        code = response.status
        try:
            if code in (429, 503):
                wait = backoff_ms(attempt, response.retry_after)
                emit("retry", cursor, code, wait, f"Retry {cursor} in {wait} ms.")
                sleep_ms(wait)
                attempt += 1
                continue
            if code != 200:
                raise StopSync(f"Unexpected HTTP {code}.")
            counts = ledger.commit(cursor, response.body, interrupt)
        except StopSync as exc:
            emit("stop", cursor, code, 0, str(exc))
            raise
        except Interrupted as exc:
            emit("rollback", cursor, code, 0, str(exc))
            raise
        emit("commit", cursor, code, 0, "{inserted} added, {updated} updated, "
             "{ignored} duplicate or older.".format(**counts))
        return
