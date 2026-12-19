# Why does a 25-ticket inbox get slower?

A busy tenant asks for the newest 25 open tickets. The compound primary key already finds that tenant. It cannot put open tickets in the requested order, so SQLite has more work to do as the tenant grows. This standalone study uses generated tickets in memory and leaves the import ledger untouched.

## Reproduce

Run from this directory with Python 3.9+ and the standard library. Each run creates three databases with identical rows. JSON includes the SQLite version, actual query plans, progress counts and page allocation.

```sh
python3 -B plan.py --rows 2000
python3 -B plan.py --rows 12000
```

## Query and correctness

```sql
SELECT ticket_id, updated, version FROM tickets
WHERE tenant = ? AND state = ? AND updated <= ?
ORDER BY updated DESC, ticket_id DESC LIMIT ?
```

Half the sample belongs to one tenant, the remainder to ten smaller tenants. Ticket IDs repeat across tenants. The second sort key breaks ties in the synthetic update time. A separate Python filter and sort checks **every returned tuple in order** for a busy queue, a small closed queue, an older cutoff and a missing tenant. A mismatch aborts the run. All 12 comparisons passed at each size.

## Measurements

Reference run on SQLite 3.51.1, 4,096-byte pages. The first two columns count SQLite progress callbacks for one busy-queue read. The last two describe the 12,000-ticket database.

| Index configuration | Read at 2,000 | Read at 12,000 | Insert 100 more | Allocated before inserts |
| --- | ---: | ---: | ---: | ---: |
| Primary key only | 14,081 | 84,081 | 2,600 | 504 KiB |
| Ordered index | 243 | 243 | 3,400 | 892 KiB |
| Covering index | 217 | 217 | 3,500 | 924 KiB |

- **Primary key** on `(tenant, ticket_id)`. The plan reports a tenant search and a temporary B-tree for sorting. Even the expensive plan says `SEARCH`. The engine must consider the tenant's backlog to find the latest tickets.
- **Ordered** adds `(tenant, state, updated DESC, ticket_id DESC)`. Equality keys narrow the range and the remaining keys supply the order. SQLite can stop once the limit is satisfied. It still reads the table for each selected version.
- **Covering** adds `version` as the last column of the ordered index. The plan reports `USING COVERING INDEX`. The index supplies all requested fields. The additional 32 KiB and 100 insert callbacks save 26 callbacks per busy read in this run.

## Decision for the next shift

Start with the ordered index for a mixed workload. It removes the temporary sort and costs less on inserts than the covering variant. For read-heavy deployments, measure the covering variant on representative traffic. For an absent tenant the primary key alone took 23 callbacks and the ordered index took 31. The optimization depends on the queue.

Set the progress interval to one to approximate VM instruction counts. Callbacks can include preparation work. They do **not** count rows visited, disk reads or elapsed time. The 100 inserts share a transaction, with begin and commit outside the counter. Page allocation covers the whole in-memory database. It excludes temporary sorting space, journal traffic and process memory. These inputs have no concurrency, network delays or real customer records.

The plan text and counters are observations. For example SQLite 3.54.0 reported 84,083, 244 and 218 busy-read callbacks at 12,000 rows. Check the raw plan details when the summary flags differ across versions. The [tests](test_plan.py) verify correctness without fixing an optimizer choice or an instruction count.
