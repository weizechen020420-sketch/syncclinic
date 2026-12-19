-- Run against the SQLite file created with --store.
-- Reconcile the page journal, durable checkpoint and materialized ticket keys.
WITH journal AS (
    SELECT COUNT(*) AS committed_pages,
           COALESCE(SUM(inserted), 0) AS added,
           COALESCE(SUM(updated), 0) AS changed,
           COALESCE(SUM(ignored), 0) AS skipped
    FROM pages
),
observed AS (
    SELECT COUNT(*) AS stored,
           COUNT(CASE WHEN state = 'closed' THEN 1 END) AS closed
    FROM tickets
)
SELECT cursor AS next_cursor,
       committed_pages, added + changed + skipped AS committed_rows,
       added, changed, skipped, stored, closed,
       CASE
           WHEN added <> stored THEN 'COUNT_MISMATCH'
           WHEN EXISTS (SELECT 1 FROM pages p WHERE p.cursor = position.cursor)
               THEN 'REPEATED_CHECKPOINT'
           WHEN cursor IS NOT NULL THEN 'INCOMPLETE'
           WHEN committed_pages = 0 THEN 'EMPTY_JOURNAL'
           ELSE 'BALANCED'
       END AS reconciliation
FROM position CROSS JOIN journal CROSS JOIN observed
WHERE singleton = 1;
