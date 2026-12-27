import csv
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from ops_pipeline.ingest import ingest, initialize


def test_schema_is_repeatable_and_enforces_foreign_keys(db):
    initialize(db)
    initialize(db)
    tables = db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    assert {row[0] for row in tables} == {
        "ingest_runs",
        "accounts",
        "transactions",
        "quarantine_rows",
    }
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        db.execute("INSERT INTO quarantine_rows VALUES (7, 2, 'BAD_DATE', NULL, '[]')")


def test_normalized_transaction_and_original_file_digest(db, day1):
    result = ingest(db, day1)
    assert not result.skipped
    assert db.execute("SELECT sha256, row_count FROM ingest_runs").fetchone() == (
        hashlib.sha256(day1.read_bytes()).hexdigest(),
        10,
    )
    assert db.execute(
        "SELECT transaction_id, account_id, amount_cents FROM transactions WHERE row_number = 3"
    ).fetchone() == ("TX-002", "AC-100", 1010)


def test_decimal_precision_survives_sql_sum(db, feed):
    ingest(db, feed("A,AC-100,2026-01-01,0.29,100.29", "B,AC-100,2026-01-01,999999999999.69,0"))
    assert db.execute("SELECT SUM(amount_cents) FROM transactions").fetchone() == (99999999999998,)


@pytest.mark.parametrize(
    "amount", ["-1.00", "0", "1.001", "NaN", "1e2", "12x", "", "1000000000000"]
)
def test_invalid_amount_is_never_rounded_or_posted(db, feed, amount):
    ingest(db, feed(f"T,AC-100,2026-01-01,{amount},0"))
    assert db.execute("SELECT rejection_code FROM quarantine_rows").fetchone() == (
        "INVALID_AMOUNT",
    )
    assert db.execute("SELECT COUNT(*) FROM transactions").fetchone() == (0,)


@pytest.mark.parametrize(
    ("fields", "code"),
    [
        ("T,AC-100,2026-02-29,1,101", "BAD_DATE"),
        ("T,AC-100,20260101,1,101", "BAD_DATE"),
        ("T,AC-999,2026-01-01,1,101", "MISSING_ACCOUNT"),
        ("T,,2026-01-01,1,101", "MISSING_ACCOUNT"),
        (",AC-100,2026-01-01,1,101", "INVALID_TXN_ID"),
        ("T,AC-100,2026-01-01,1,?", "INVALID_BALANCE"),
        ("T,AC-100,2026-01-01,1", "SCHEMA_DRIFT"),
        ("T,AC-100,2026-01-01,1,101,USD", "SCHEMA_DRIFT"),
    ],
)
def test_quarantine_preserves_source_fields(db, feed, fields, code):
    ingest(db, feed(fields))
    number, reason, raw = db.execute(
        "SELECT row_number, rejection_code, raw_json FROM quarantine_rows"
    ).fetchone()
    assert (number, reason, json.loads(raw)) == (2, code, fields.split(","))


def test_duplicate_headers_route_entire_file_to_quarantine(db, feed):
    header = "account_id,transaction_id,posted_on,amount,amount"
    ingest(db, feed("AC-100,X,2026-01-01,10,110", "AC-200,Y,2026-01-01,9,259", header=header))
    assert db.execute("SELECT rejection_code FROM quarantine_rows").fetchall() == [
        ("SCHEMA_DRIFT",),
        ("SCHEMA_DRIFT",),
    ]
    assert json.loads(
        db.execute("SELECT header_json FROM ingest_runs").fetchone()[0]
    ) == header.split(",")


def test_first_valid_id_wins_even_if_an_earlier_attempt_was_bad(db, feed):
    ingest(
        db,
        feed(
            "T,AC-100,2026-01-01,?,100",
            "t,AC-100,2026-01-01,1,101",
            " T ,AC-200,2026-01-01,500,750",
        ),
    )
    assert db.execute("SELECT account_id, amount_cents FROM transactions").fetchall() == [
        ("AC-100", 100)
    ]
    assert db.execute(
        "SELECT rejection_code FROM quarantine_rows ORDER BY row_number"
    ).fetchall() == [("INVALID_AMOUNT",), ("DUPLICATE_TXN",)]


def test_same_bytes_at_another_path_are_a_no_op(db, day1, tmp_path):
    original = ingest(db, day1)
    copy = tmp_path / "copy.csv"
    copy.write_bytes(day1.read_bytes())
    changes = db.total_changes
    replay = ingest(db, copy)
    assert replay.skipped and replay.run_id == original.run_id
    assert db.total_changes == changes


def test_force_keeps_existing_transactions_and_audits_new_attempt(db, day1):
    ingest(db, day1)
    second = ingest(db, day1, force=True)
    assert db.execute("SELECT forced FROM ingest_runs ORDER BY run_id").fetchall() == [(0,), (1,)]
    assert db.execute("SELECT COUNT(*), SUM(amount_cents) FROM transactions").fetchone() == (
        4,
        8000,
    )
    assert db.execute("SELECT COUNT(*) FROM quarantine_rows WHERE run_id = 2").fetchone() == (10,)
    assert ingest(db, day1).run_id == second.run_id


def test_unreadable_record_rolls_back_whole_batch_and_allows_retry(db, feed):
    row = "T,AC-100,2026-01-01,1,101"
    with pytest.raises(csv.Error):
        ingest(db, feed(row, '"unclosed'))
    for table in ("ingest_runs", "transactions", "quarantine_rows", "accounts"):
        assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)
    assert not ingest(db, feed(row)).skipped


def test_concurrent_imports_share_one_committed_run(day1, tmp_path):
    path = tmp_path / "shared.db"

    def load(_):
        with closing(sqlite3.connect(path)) as connection:
            return ingest(connection, day1)

    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = list(pool.map(load, range(2)))
    assert sorted((r.run_id, r.skipped) for r in attempts) == [(1, False), (1, True)]
