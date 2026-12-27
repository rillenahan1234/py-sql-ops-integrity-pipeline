from decimal import Decimal

from ops_pipeline.audit import audit
from ops_pipeline.ingest import ingest


def test_first_batch_accounts_for_every_record(db, day1):
    report = audit(db, ingest(db, day1), Decimal(60))
    b = report["batch"]
    assert (b["accepted"], b["quarantined"], b["duplicate_attempts"]) == (4, 6, 1)
    assert b["quarantine_pct"] == "60.00" and not b["threshold_exceeded"]
    assert {r["rejection_code"]: r["rows_rejected"] for r in report["reasons"]} == {
        "MISSING_ACCOUNT": 1,
        "BAD_DATE": 1,
        "SCHEMA_DRIFT": 1,
        "INVALID_AMOUNT": 2,
        "DUPLICATE_TXN": 1,
    }
    assert all(account["gap_cents"] == 0 for account in report["accounts"])


def test_incremental_load_reconciles_against_full_history(db, day1, day2):
    ingest(db, day1)
    report = audit(db, ingest(db, day2), Decimal(5))
    b = report["batch"]
    assert (b["accepted"], b["quarantined"], b["revenue_cents"]) == (8, 2, 30000)
    assert b["threshold_exceeded"]
    assert report["duplicates"] == [
        {
            "row_number": 10,
            "transaction_id": "TX-003",
            "original_run_id": 1,
            "original_row_number": 4,
        }
    ]
    assert [(r["account_id"], r["expected_cents"], r["gap_cents"]) for r in report["accounts"]] == [
        ("AC-100", 21510, 0),
        ("AC-200", 39725, -500),
        ("AC-300", 11765, 0),
    ]
    assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_daily_flags_include_exact_doubling_and_drop(db, day1, day2, feed):
    ingest(db, day1)
    ingest(db, day2)
    batch = ingest(db, feed("Z,AC-100,2026-04-05,150,365.10"))
    days = audit(db, batch, Decimal(5))["daily"]
    assert [
        (d["volume"], d["revenue_cents"], d["volume_outlier"], d["revenue_outlier"]) for d in days
    ] == [(4, 8000, 0, 0), (8, 30000, 1, 1), (1, 15000, 1, 1)]
    assert days[0]["previous_volume"] is None
    assert days[2]["previous_revenue_cents"] == 30000


def test_running_balance_catches_temporary_gap_and_sorts_by_id(db, feed):
    batch = ingest(db, feed("B,AC-100,2026-01-01,2,103", "A,AC-100,2026-01-01,1,99"))
    active, unused, _ = audit(db, batch, Decimal(0))["accounts"]
    assert (active["gap_cents"], active["mismatched_rows"]) == (0, 1)
    assert (unused["expected_cents"], unused["gap_cents"]) == (25000, None)


def test_threshold_compares_before_rounding(db, feed):
    batch = ingest(db, feed("A,AC-100,2026-01-01,1,101", "B,AC-100,2026-01-01,1,102", "bad"))
    summary = audit(db, batch, Decimal("33.33"))["batch"]
    assert summary["quarantine_pct"] == "33.33" and summary["threshold_exceeded"]
