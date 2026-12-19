# SyncClinic

[**Explore five sync scenarios**](https://weizechen020420-sketch.github.io/syncclinic/) · [Request history](cases.json) · [SQLite audit](audit.sql) · [Index trade-offs](INDEXING.md) · [中文导读](#中文导读)

**A helpdesk import dies halfway through page two. What should the next shift do?**

Open **Interrupted write**. The client gets an HTTP 503, retries, then loses the transaction just before the checkpoint advances. The database still has three tickets. A new connection reads the saved cursor, requests page two again and finishes with all nine expected tickets. You can check every ticket ID, version and state.

This AI-assisted personal project uses synthetic support tickets. Requests and responses use Python’s HTTP/1.1 client and server over a local socket pair. Everything runs offline without a listener, external service, credentials or third-party package.

Try [Cursor cycle](https://weizechen020420-sketch.github.io/syncclinic/#cycle-2) and choose **Show recovery**. The second run reopens the same database and needs only two more requests. [Inspect both runs](repair.json).

## Run the incident

From this directory, use Python 3.9+ on macOS or Linux.

```sh
python3 -B syncclinic.py --case restart
python3 -B syncclinic.py --check
python3 -B -m unittest discover
```

The first command prints the incident in JSON. The second rebuilds [the saved scenarios](cases.json) and compares the bytes. The third includes [failure-injection and recovery tests](test_syncclinic.py). To retain a database, pass a **new** filename. Existing files are refused.

```sh
python3 -B syncclinic.py --case updates --store tickets.sqlite
sqlite3 -readonly -header -column tickets.sqlite < audit.sql
```

The second line uses the optional SQLite command-line client. Expect nine committed input rows with six inserts, one update and two skipped rows. Six unique tickets remain, three closed. T01 stays closed after an old version arrives. The audit checks counts and cursor consistency. The Python runner independently compares the final records with a known fixture.

## What fails and what survives?

| Case | HTTP requests | Scheduled delay | Committed pages | Stored / expected | Outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| `clean` | 3 | 0 ms | 3 | 9 / 9 | All records match |
| `throttle` | 5 | 1,500 ms | 3 | 9 / 9 | Two 429s, including a one-second server hint |
| `restart` | 5 | 250 ms | 3 | 9 / 9 | 503, rollback, reopen, refetch |
| `updates` | 3 | 0 ms | 3 | 6 / 6 | One update, one duplicate and one stale event |
| `cycle` | 2 | 0 ms | 1 | 3 / 9 | Stop with the next cursor still at `p2` |

The virtual clock **records** delays without sleeping. The client allows two retries per page for 429 and 503 combined. Backoff starts at 250 ms and doubles once. A larger supported `Retry-After` takes precedence. Only integer delay hints from 0 through 30 seconds with one or two digits are accepted. Unsupported hints or other unsuccessful statuses stop the run. A request count includes retries. The `received` counter includes only rows in committed pages.

## Shift handoff · What if the API sends us in a circle?

**Impact.** Only three of nine expected records are durable. Keep downstream reporting paused. A 200 response can still contain an invalid continuation cursor.

**Reproduce.** Run the next commands separately. The first deliberately returns exit code 1, and the second should show `INCOMPLETE` at `p2`.

```sh
python3 -B syncclinic.py --case cycle --store blocked.sqlite
sqlite3 -readonly -header -column blocked.sqlite < audit.sql
```

**Diagnose.** The first page points to `p2`. The second points back to `start`. Ask the source owner to verify pagination for that snapshot. Advancing the cursor by hand could lose a page.

**Validate a fix.** Start a separate reproduction with a corrected source available after the failure.

```sh
python3 -B syncclinic.py --case cycle --repair --store repaired.sqlite
sqlite3 -readonly -header -column repaired.sqlite < audit.sql
```

The command reproduces the stop, closes the connection and resumes the same new database against a fixture where page two leads to page three. It leaves the earlier blocked database untouched. Compare `before` and `after` in the JSON. Only `p2` and `p3` are fetched during recovery. The request history covers each session separately. Page counters span both sessions. Check for nine matching tickets, a null cursor and a `BALANCED` journal.

Exit 0 means the chosen verification passed. Exit 1 means a single scenario failed to complete or match its target. Exit 2 indicates a usage, file, database or snapshot error. The full-suite check explicitly expects the cycle to be caught.

## Where to read the implementation

- [HTTP fixture](local_api.py) serializes each response and sends it through an unnamed socket pair. The client never follows redirects or accepts a user-supplied URL.
- [Replication logic](replicator.py) validates schema and cursor tokens, then starts an immediate SQLite transaction. A page journal, the ticket writes and the next cursor commit together. A second writer holding a stale cursor cannot advance the checkpoint.
- [Scenario runner](syncclinic.py) injects one exception between the writes and checkpoint update. It closes SQLite, reopens the same file and checks the latest ticket versions against an independent target.
- [Queue index experiment](plan.py) runs separately on 12,000 simulated multi-tenant tickets by default. Run `python3 -B plan.py` to compare three index choices. Inspect read work, insertion work and allocated pages together. SQLite progress callbacks vary by engine version and do not measure elapsed time.

### Scope and limits

The simulator assumes one logical writer, stable page contents during retries, monotonically versioned ticket updates and a maximum of 100 pages. A same-version conflict with the currently stored state blocks the page. Older versions are ignored. Deletion events and cross-snapshot reconciliation are outside this model. The injected exception exercises transaction rollback and reopening. A full process crash, physical disk failure, internet latency and production service availability would require separate tests.

## 中文导读

先打开[交互演示](https://weizechen020420-sketch.github.io/syncclinic/)，选择 **Interrupted write**。把游标理解成“下次从哪一页接着读”。第二页写到一半出错，本页数据和进度一起撤回。重开数据库时仍从第二页开始，所以不用重跑第一页。

再选 **Cursor cycle**。第二页错误地指回第一页，即使服务器返回成功，也应该停下来核对。此时只有 3 条工单，不能声称 9 条都已同步。点 **Show recovery** 或运行上面的 `--repair` 示范，观察修正分页后如何从断点补齐。这里的工单均为模拟数据。
