"""Run the importer and evaluate a batch quarantine threshold."""

import argparse
import csv
import sqlite3
import sys
from contextlib import closing
from decimal import Decimal, InvalidOperation
from pathlib import Path

from .audit import audit, publish
from .ingest import PACKAGE, ingest


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # Reserve exit 2 for completed reports that crossed the threshold.
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


def percentage(value: str) -> Decimal:
    try:
        limit = Decimal(value)
        if limit.is_finite() and 0 <= limit <= 100:
            return limit
    except InvalidOperation:
        pass
    raise argparse.ArgumentTypeError("expected a percentage between 0 and 100")


def main() -> int:
    parser = Parser(description=__doc__)
    run = parser.add_subparsers(required=True).add_parser("run")
    run.add_argument("--db", type=Path, required=True)
    run.add_argument("--input", type=Path, required=True)
    run.add_argument("--report", type=Path, required=True, help="write .md and adjacent .json")
    run.add_argument(
        "--accounts",
        type=Path,
        default=PACKAGE / "accounts.csv",
        help="opening roster for a new database",
    )
    run.add_argument("--force", action="store_true", help="record a new attempt for known bytes")
    run.add_argument(
        "--max-quarantine-pct",
        type=percentage,
        default=Decimal(5),
        help="fail above this percentage (default: 5)",
    )
    args = parser.parse_args()
    try:
        if args.report.suffix != ".md":
            raise ValueError("--report must end in .md")
        files = [args.input, args.accounts, args.db, args.report, args.report.with_suffix(".json")]
        if len({path.resolve() for path in files}) != len(files):
            raise ValueError("use separate paths for database, inputs and reports")
        with closing(sqlite3.connect(args.db)) as db:
            batch = ingest(db, args.input, force=args.force, roster=args.accounts)
            report = audit(db, batch, args.max_quarantine_pct)
        publish(report, args.report)
    except (OSError, ValueError, csv.Error, sqlite3.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    b = report["batch"]
    action = "skipped replay of" if batch.skipped else "imported"
    print(
        f"{action} batch {batch.run_id}: {b['accepted']} posted, "
        f"{b['quarantined']} quarantined ({b['quarantine_pct']}%); "
        f"reports: {args.report}, {args.report.with_suffix('.json')}"
    )
    if b["threshold_exceeded"]:
        print(f"quarantine rate exceeds {args.max_quarantine_pct}%", file=sys.stderr)
        return 2
    return 0
