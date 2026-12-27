-- name: batch
WITH posted AS (
    SELECT COUNT(*) AS accepted, COALESCE(SUM(amount_cents), 0) AS revenue_cents
    FROM transactions WHERE run_id = :run_id
), rejected AS (
    SELECT COUNT(*) AS quarantined,
           COUNT(CASE WHEN rejection_code = 'DUPLICATE_TXN' THEN 1 END) AS duplicate_attempts
    FROM quarantine_rows WHERE run_id = :run_id
)
SELECT run_id, source_file, sha256, forced, row_count, accepted, quarantined,
       duplicate_attempts, revenue_cents
FROM ingest_runs CROSS JOIN posted CROSS JOIN rejected
WHERE run_id = :run_id;

-- name: reasons
SELECT rejection_code, COUNT(*) AS rows_rejected
FROM quarantine_rows WHERE run_id = :run_id
GROUP BY rejection_code ORDER BY rejection_code;

-- name: duplicates
SELECT q.row_number, q.transaction_id, t.run_id AS original_run_id,
       t.row_number AS original_row_number
FROM quarantine_rows q
JOIN transactions t ON t.transaction_id = q.transaction_id
WHERE q.run_id = :run_id AND q.rejection_code = 'DUPLICATE_TXN'
ORDER BY q.row_number;

-- name: accounts
-- Same-day transaction IDs sort in posting order under the feed contract.
WITH running AS (
    SELECT account_id, balance_after_cents,
           SUM(amount_cents) OVER (
               PARTITION BY account_id ORDER BY posted_on, transaction_id
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS charges_cents,
           ROW_NUMBER() OVER (
               PARTITION BY account_id ORDER BY posted_on DESC, transaction_id DESC
           ) AS latest
    FROM transactions
), checked AS (
    SELECT a.account_id, a.client, a.opening_cents, r.latest,
           a.opening_cents + COALESCE(r.charges_cents, 0) AS expected_cents,
           r.balance_after_cents AS reported_cents,
           r.balance_after_cents - (a.opening_cents + r.charges_cents) AS gap_cents
    FROM accounts a LEFT JOIN running r ON a.account_id = r.account_id
)
SELECT account_id, client, opening_cents, expected_cents, reported_cents, gap_cents,
       mismatched_rows
FROM (
    SELECT checked.*,
           COUNT(CASE WHEN gap_cents <> 0 THEN 1 END)
               OVER (PARTITION BY account_id) AS mismatched_rows
    FROM checked
) balances
WHERE latest = 1 OR latest IS NULL ORDER BY account_id;

-- name: daily
-- Compare active posting dates only. All amounts and counts are positive.
WITH totals AS (
    SELECT posted_on, COUNT(*) AS volume, SUM(amount_cents) AS revenue_cents
    FROM transactions GROUP BY posted_on
), compared AS (
    SELECT totals.*,
           LAG(volume) OVER (ORDER BY posted_on) AS previous_volume,
           LAG(revenue_cents) OVER (ORDER BY posted_on) AS previous_revenue_cents
    FROM totals
)
SELECT compared.*,
       CASE WHEN volume / 2 >= previous_volume OR volume <= previous_volume / 2
            THEN 1 ELSE 0 END AS volume_outlier,
       CASE WHEN revenue_cents / 2 >= previous_revenue_cents
                  OR revenue_cents <= previous_revenue_cents / 2
            THEN 1 ELSE 0 END AS revenue_outlier
FROM compared ORDER BY posted_on;
