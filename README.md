# Billing CSV integrity pipeline

A billing export lands twice. Someone changes a column in a spreadsheet. A client ID has a trailing space. The file still opens, and the revenue total is wrong.

This CLI checks each charge before it reaches the ledger. It keeps rejected rows with their source record numbers and shows where the ledger disagrees with the billing system.

The two sample exports contain **20 rows**. Twelve post for **$380.00**. Eight go to quarantine. The second export reports a closing balance **$5.00 short** for Juniper Logistics.

```text
Billing CSV --> SHA-256 --> ingest_runs --> known file? --> reuse batch
                                |
                             new batch
                                |
Account roster --> accounts --> validate --> quarantine_rows (code + raw fields)
                                |
                           transactions
                                |
                 SQL audit of batch and ledger
                                |
                     Markdown + JSON + exit code
```

## Run it

Use Python 3.11 or 3.12. The pipeline runs on the standard library and SQLite. Tests use pytest.

```sh
git clone https://github.com/rillenahan1234/py-sql-ops-integrity-pipeline.git
cd py-sql-ops-integrity-pipeline
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
pytest -v
```

Start with a fresh database. Day one deliberately trips the default 5% quarantine limit. Both reports are written before the command exits with **2**.

```sh
python -m ops_pipeline run --db ops.db --input data/sample_feed.csv --report out/audit.md
echo $?
cat out/audit.md
```

Day two reorders the columns and repeats a charge from day one. Use a 20% limit to check the exact boundary. This run exits with **0**.

```sh
python -m ops_pipeline run --db ops.db --input data/sample_feed_day2.csv --report out/day2.md --max-quarantine-pct 20
cat out/day2.md
python -m json.tool out/day2.json
```

| Exit | What happened | Operator action |
| --- | --- | --- |
| 0 | Batch quarantine rate is at or below the limit. | Check balance gaps and activity flags before closing the day. |
| 1 | Invalid command, unreadable file, database error or report failure. | Fix the error and rerun. A committed batch can regenerate reports. |
| 2 | Batch quarantine rate exceeds the limit. Valid charges are committed. | Hold downstream publication and inspect rejected rows. |

The gate compares the unrounded percentage. Balance gaps and activity flags are advisory.

## Day two report excerpt

```text
## Batch 2 (imported)

- Rows received: 10
- Posted: 8 (USD 300.00)
- Quarantined: 2 (20.00%)
- Duplicate attempts: 1
- Quarantine limit: 20% (OK)
```

Row 10 repeats TX-003 from batch 1, row 4.

| Account | Opening | Expected | Reported | Gap | Mismatched rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| AC-100 | 100.00 | 215.10 | 215.10 | 0.00 | 0 |
| AC-200 | 250.00 | 397.25 | 392.25 | -5.00 | 1 |
| AC-300 | 0.00 | 117.65 | 117.65 | 0.00 | 0 |

| Date | Charges | Revenue (USD) | Flags |
| --- | ---: | ---: | --- |
| 2026-04-01 | 4 | 80.00 | none |
| 2026-04-02 | 8 | 300.00 | volume, revenue |

The batch counts cover one import. Account balances and daily activity cover the current ledger. [The SQL](src/ops_pipeline/queries.sql) adds each charge to the opening balance with `SUM() OVER`, checks every reported balance and selects the latest with `ROW_NUMBER()`. A negative gap means the export reports less than expected. `LAG()` flags a count or dollar total at least twice or at most half the previous active day's value.

## Feed contract

- Send UTF-8 CSV with a header. Use `transaction_id,account_id,posted_on,amount,balance_after` in any order. Extra, missing or repeated headers quarantine every data row as `SCHEMA_DRIFT`. A wrong field count affects only that row.
- The first valid charge wins. IDs are trimmed and uppercased. Transaction IDs use 1 to 64 letters, digits, underscores or hyphens and start with a letter or digit. Same-day IDs must sort in posting order. Use zero padding.
- Dates must be real calendar dates in `YYYY-MM-DD`. This feed accepts positive USD charges and nonnegative balances with up to 12 whole digits and two decimal places. Python parses with `Decimal`. SQL and JSON use integer cents.
- The [sample roster](src/ops_pipeline/accounts.csv) supplies client names and opening balances. Pass `--accounts path/to/accounts.csv` on the first run to supply your own. The roster is loaded once per database. Use a fresh database for a different set of opening balances.
- The importer reads a file snapshot into memory. If decoding or CSV parsing fails, the batch never commits. Each parseable data record in a committed batch has one outcome.

## Investigate and retry

Run this query against `ops.db`. Record 1 is the header. The first failed check determines the code.

```sql
SELECT r.source_file, q.row_number, q.rejection_code, q.raw_json
FROM quarantine_rows q
JOIN ingest_runs r ON r.run_id = q.run_id
ORDER BY q.run_id, q.row_number;
```

Review `DUPLICATE_TXN` against the original posting. Check `MISSING_ACCOUNT` with the roster owner. Correct `INVALID_TXN_ID`, `BAD_DATE`, `INVALID_AMOUNT`, `INVALID_BALANCE` and `SCHEMA_DRIFT` at the source. Export just the corrected rows with a header. Never commit client feeds, databases or reports. The quarantine table keeps the original field values.

A renamed copy has the same SHA-256 digest. Rerunning it skips writes and reports the latest matching batch against the current ledger. Use `--force` to record a new attempt. Previously posted IDs still go to quarantine, so the same charge cannot increase revenue twice.

[Riley Lenahan](https://rillenahan1234.github.io/lenahan-systems/) | [GitHub](https://github.com/rillenahan1234)
