"""Run a synthetic helpdesk import with a durable local checkpoint."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys
import tempfile

from local_api import TicketAPI
from replicator import Interrupted, Ledger, StopSync, advance


CASES = {
    "clean": ("First import", "Three pages deliver nine unique tickets."),
    "throttle": ("Rate limit", "Two HTTP 429 responses delay the second page. "
                 "A server hint and exponential backoff set the retry schedule."),
    "restart": ("Interrupted write", "After HTTP 503, a write fails before the checkpoint. "
                "A new connection resumes at the last durable position."),
    "updates": ("Changing tickets", "A newer version closes T01. An old version arrives "
                "later, and a repeated copy of T02 should have no effect."),
    "cycle": ("Cursor cycle", "The second page points back to the first. "
              "Stop before saving a page that fails the pagination contract."),
}
HERE = Path(__file__).resolve().parent


def reference(case):
    """Independent target states for this fixed catalog of examples."""
    states = ("open", "open", "closed", "open", "open", "closed", "open", "open", "closed")
    result = [dict(id=f"T{i:02d}", version=1, state=s) for i, s in enumerate(states, 1)]
    if case == "updates":
        result[0] = dict(id="T01", version=2, state="closed")
        return result[:6]
    return result


def run(case, path):
    title, summary = CASES[case]
    api = TicketAPI(case)
    ledger = Ledger(path)
    events, delays = [], []
    restarts = 0

    def emit(kind, cursor, status, wait, detail):
        events.append(dict(step=len(events) + 1, kind=kind, cursor=cursor,
                           status=status, wait_ms=wait, stored=len(ledger.records()),
                           checkpoint=ledger.cursor, detail=detail))

    try:
        while ledger.cursor is not None:
            inject = case == "restart" and restarts == 0 and ledger.cursor == "p2"
            try:
                advance(ledger, api.get, emit, delays.append, inject)
            except Interrupted:
                if not inject:
                    raise
                ledger.close()
                ledger = Ledger(path)
                restarts += 1
                emit("resume", ledger.cursor, None, 0, "Reopened SQLite at the saved cursor.")
            except StopSync:
                break
        records = ledger.records()
        oracle = reference(case)
        complete = ledger.cursor is None
        return dict(id=case, title=title, summary=summary,
                    decision="COMPLETE" if complete else "STOPPED",
                    requests=len(api.paths), retries=len(delays), wait_ms=sum(delays),
                    restarts=restarts, **ledger.counts(), stored=len(records),
                    expected=len(oracle), verified=complete and records == oracle,
                    checkpoint=ledger.cursor, events=events, records=records)
    finally:
        ledger.close()


def document():
    with tempfile.TemporaryDirectory() as folder:
        return {"cases": [run(name, Path(folder) / (name + ".sqlite")) for name in CASES]}


def dump(data):
    return json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--case", choices=CASES)
    mode.add_argument("--check", action="store_true", help="compare all runs with cases.json")
    parser.add_argument("--store", type=Path, help="create a new SQLite file for --case")
    parser.add_argument("--repair", action="store_true",
                        help="after the cycle stop, fix the source and resume from disk")
    args = parser.parse_args(argv)
    if args.repair and args.case != "cycle":
        parser.error("--repair requires --case cycle")
    if args.store and not args.case:
        parser.error("--store requires --case")
    try:
        if args.case:
            with tempfile.TemporaryDirectory() as folder:
                db = Path(folder) / "demo.sqlite"
                if args.store:
                    db = args.store.absolute()
                    with db.open("xb"):
                        pass
                data = run(args.case, db)
                verified = data["verified"]
                if args.repair:
                    if data["decision"] != "STOPPED" or data["checkpoint"] != "p2":
                        raise ValueError("Expected a stop at the second page.")
                    resumed = run("clean", db)
                    verified = resumed["verified"] and resumed["requests"] == 2
                    data = {"before": data, "after": resumed}
            print(dump(data), end="")
            return int(not verified)
        cases = document()
        for item in cases["cases"]:
            if item["id"] == "cycle":
                if (item["decision"], item["checkpoint"], item["records"]) != (
                        "STOPPED", "p2", reference("cycle")[:3]):
                    raise ValueError("Cycle scenario did not preserve the first page.")
            elif not item["verified"]:
                raise ValueError(f"Unexpected result for {item['id']}.")
        text = dump(cases)
        if args.check:
            if (HERE / "cases.json").read_bytes() != text.encode("utf-8"):
                raise ValueError("cases.json differs from the replay.")
            print("PASS | 5 HTTP scenarios reproduced | 4 complete | 1 expected stop")
        else:
            print(text, end="")
        return 0
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"SyncClinic: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
