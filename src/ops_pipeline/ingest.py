"""Import a byte-for-byte snapshot of a CSV in one SQLite transaction."""

import csv
import hashlib
import io
import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import date
from pathlib import Path

PACKAGE = Path(__file__).parent
FIELDS = {"transaction_id", "account_id", "posted_on", "amount", "balance_after"}
_AMOUNT_RE = re.compile(r"[0-9]{1,12}(?:\.[0-9]{1,2})?")
_OPENING_RE = re.compile(r"[0-9]{1,14}")
_TXN_ID_RE = re.compile(r"[A-Z0-9][A-Z0-9_-]{0,63}")


@dataclass(frozen=True)
class Batch:
    run_id: int
    skipped: bool


class Reject(ValueError):
    """The first failed validation determines a row's routing code."""


def cents(value: str, *, balance: bool = False) -> int:
    # Limit magnitude before arithmetic. Reject exponents, signs and rounding.
    if not _AMOUNT_RE.fullmatch(value):
        raise Reject("INVALID_BALANCE" if balance else "INVALID_AMOUNT")
    whole, sep, frac = value.partition(".")
    amount = int(whole) * 100 + (int(frac.ljust(2, "0")) if sep else 0)
    if not balance and amount == 0:
        raise Reject("INVALID_AMOUNT")
    return amount


def initialize(db: sqlite3.Connection) -> None:
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript((PACKAGE / "schema.sql").read_text(encoding="utf-8"))


def load_accounts(db: sqlite3.Connection, roster: Path) -> None:
    """Bootstrap once. A new export must never reset opening balances."""
    if db.execute("SELECT 1 FROM accounts LIMIT 1").fetchone():
        return
    with roster.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream, strict=True)
        if next(rows, None) != ["account_id", "client", "opening_cents"]:
            raise ValueError("expected account_id,client,opening_cents in roster")
        for key, client, opening in rows:
            if not key.strip() or not client.strip() or not _OPENING_RE.fullmatch(opening):
                raise ValueError("invalid account roster entry")
            db.execute(
                "INSERT INTO accounts VALUES (?, ?, ?)",
                (key.strip().upper(), client.strip(), int(opening)),
            )
    if not db.execute("SELECT 1 FROM accounts LIMIT 1").fetchone():
        raise ValueError("empty account roster")


def post(
    db: sqlite3.Connection,
    run_id: int,
    number: int,
    txn: str,
    row: dict,
    valid_accounts: set[str] | None = None,
) -> None:
    if not _TXN_ID_RE.fullmatch(txn):
        raise Reject("INVALID_TXN_ID")
    try:
        account = row["account_id"].upper()
        if valid_accounts is not None:
            if account not in valid_accounts:
                raise Reject("MISSING_ACCOUNT")
        elif not db.execute(
            "SELECT 1 FROM accounts WHERE account_id = ?", (account,)
        ).fetchone():
            raise Reject("MISSING_ACCOUNT")
        posted = row["posted_on"]
        try:
            parsed = date.fromisoformat(posted)
        except ValueError:
            raise Reject("BAD_DATE") from None
        if parsed.isoformat() != posted:
            raise Reject("BAD_DATE")
        amount_cents = cents(row["amount"])
        balance_cents = cents(row["balance_after"], balance=True)
    except Reject:
        if db.execute(
            "SELECT 1 FROM transactions WHERE transaction_id = ?", (txn,)
        ).fetchone():
            raise Reject("DUPLICATE_TXN") from None
        raise
    cursor = db.execute(
        """INSERT OR IGNORE INTO transactions
           (transaction_id, account_id, posted_on, amount_cents, balance_after_cents,
            run_id, row_number) VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (
            txn,
            account,
            posted,
            amount_cents,
            balance_cents,
            run_id,
            number,
        ),
    )
    if cursor.rowcount == 0:
        raise Reject("DUPLICATE_TXN")


def ingest(
    db: sqlite3.Connection,
    source: Path,
    *,
    force: bool = False,
    roster: Path = PACKAGE / "accounts.csv",
) -> Batch:
    snapshot = source.read_bytes()
    digest = hashlib.sha256(snapshot).hexdigest()
    rows = csv.reader(io.StringIO(snapshot.decode("utf-8-sig"), newline=""), strict=True)
    header = next(rows, None)
    if not header:
        raise ValueError("missing CSV header")
    columns = [key.strip().lower() for key in header]
    valid_header = len(columns) == len(FIELDS) and set(columns) == FIELDS
    initialize(db)
    with db:
        # Serialize check and insert so simultaneous imports cannot both win.
        db.execute("BEGIN IMMEDIATE")
        prior = db.execute(
            "SELECT MAX(run_id) FROM ingest_runs WHERE sha256 = ?", (digest,)
        ).fetchone()[0]
        if prior is not None and not force:
            return Batch(prior, skipped=True)
        load_accounts(db, roster)
        valid_accounts = {row[0] for row in db.execute("SELECT account_id FROM accounts")}
        run_id = db.execute(
            """INSERT INTO ingest_runs (source_file, sha256, forced, header_json)
               VALUES (?, ?, ?, ?)""",
            (source.name, digest, int(force), json.dumps(header)),
        ).lastrowid
        count = 0
        for count, fields in enumerate(rows, start=1):
            number = count + 1  # Logical CSV record number, including the header.
            txn = None
            try:
                if not valid_header or len(fields) != len(columns):
                    raise Reject("SCHEMA_DRIFT")
                row = dict(zip(columns, (value.strip() for value in fields), strict=True))
                txn = row["transaction_id"].upper()
                post(db, run_id, number, txn, row, valid_accounts=valid_accounts)
            except Reject as exc:
                db.execute(
                    """INSERT INTO quarantine_rows
                       (run_id, row_number, rejection_code, transaction_id, raw_json)
                       VALUES (?, ?, ?, ?, ?)""",
                    (run_id, number, str(exc), txn, json.dumps(fields)),
                )
        if not count:
            raise ValueError("no data records in feed")
        db.execute("UPDATE ingest_runs SET row_count = ? WHERE run_id = ?", (count, run_id))
    return Batch(run_id, skipped=False)
