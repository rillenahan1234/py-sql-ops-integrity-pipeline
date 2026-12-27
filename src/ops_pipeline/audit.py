"""Read one consistent ledger snapshot and publish two views of it."""

import json
import sqlite3
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from .ingest import PACKAGE, Batch


def audit(db: sqlite3.Connection, batch: Batch, limit: Decimal) -> dict:
    queries = (PACKAGE / "queries.sql").read_text(encoding="utf-8")
    report = {}
    with db:
        db.execute("BEGIN")
        for section in queries.split("-- name: ")[1:]:
            name, sql = section.split("\n", 1)
            cursor = db.cursor()
            cursor.row_factory = sqlite3.Row
            report[name] = [dict(row) for row in cursor.execute(sql, {"run_id": batch.run_id})]

    (summary,) = report["batch"]
    report["batch"] = summary
    total = summary["row_count"]
    if summary["accepted"] + summary["quarantined"] != total:
        raise ValueError("ledger count mismatch")
    rejected = summary["quarantined"] * 100
    summary["quarantine_pct"] = f"{Decimal(rejected) / total:.2f}"
    summary["max_quarantine_pct"] = str(limit)
    summary["threshold_exceeded"] = rejected > limit * total
    summary["skipped"] = batch.skipped
    return report


def usd(cents: int | None) -> str:
    return "n/a" if cents is None else f"{Decimal(cents) / 100:,.2f}"


def markdown(report: dict) -> str:
    b = report["batch"]
    status = "EXCEEDED" if b["threshold_exceeded"] else "OK"
    action = "skipped replay" if b["skipped"] else "imported"
    lines = [
        "# Operations Audit Report",
        "",
        f"## Batch {b['run_id']} ({action})",
        "",
        f"- Rows received: {b['row_count']}",
        f"- Posted: {b['accepted']} (USD {usd(b['revenue_cents'])})",
        f"- Quarantined: {b['quarantined']} ({b['quarantine_pct']}%)",
        f"- Duplicate attempts: {b['duplicate_attempts']}",
        f"- Quarantine limit: {b['max_quarantine_pct']}% ({status})",
        "",
        "| Rejection code | Rows |",
        "| --- | ---: |",
    ]
    for reason in report["reasons"]:
        lines.append(f"| {reason['rejection_code']} | {reason['rows_rejected']} |")
    for item in report["duplicates"]:
        lines.extend(
            [
                "",
                (
                    f"Row {item['row_number']} repeats {item['transaction_id']} "
                    f"from batch {item['original_run_id']}, row {item['original_row_number']}."
                ),
            ]
        )
    lines.extend(
        [
            "",
            "## Account reconciliation (all posted charges, USD)",
            "",
            "Gap = reported closing balance minus expected closing balance.",
            "",
            "| Account | Opening | Expected | Reported | Gap | Mismatched rows |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for account in report["accounts"]:
        values = [
            usd(account[key])
            for key in ("opening_cents", "expected_cents", "reported_cents", "gap_cents")
        ]
        key = account["account_id"].replace("|", r"\|").replace("\n", " ")
        lines.append(f"| {key} | {' | '.join(values)} | {account['mismatched_rows']} |")
    lines.extend(
        [
            "",
            "## Daily activity (all posted charges)",
            "",
            "Flags compare each day with the previous active day (at least double or at most half).",
            "",
            "| Date | Charges | Revenue (USD) | Flags |",
            "| --- | ---: | ---: | --- |",
        ]
    )
    for day in report["daily"]:
        flags = [name for name in ("volume", "revenue") if day[f"{name}_outlier"]]
        lines.append(
            f"| {day['posted_on']} | {day['volume']} | {usd(day['revenue_cents'])} "
            f"| {', '.join(flags) or 'none'} |"
        )
    return "\n".join(lines) + "\n"


def publish(report: dict, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    # Stage both reports beside their destination for atomic per-file replacement.
    with TemporaryDirectory(dir=target.parent) as directory:
        md = Path(directory) / target.name
        md.write_text(markdown(report), encoding="utf-8")
        data = md.with_suffix(".json")
        data.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        data.replace(target.with_suffix(".json"))
        md.replace(target)
