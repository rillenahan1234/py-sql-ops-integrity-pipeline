import json
import sqlite3
import subprocess
import sys
from contextlib import closing


def run(tmp_path, source, *options):
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_pipeline",
            "run",
            "--db",
            "ops.db",
            "--input",
            source,
            "--report",
            "out/audit.md",
            *options,
        ],
        check=False,
        text=True,
        capture_output=True,
        cwd=tmp_path,
        timeout=15,
    )


def test_clean_cli_writes_both_formats_with_custom_roster(tmp_path, feed):
    roster = tmp_path / "accounts.csv"
    roster.write_text("account_id,client,opening_cents\nM,Example,300\n")
    result = run(tmp_path, feed("A,M,2026-01-02,1,4"), "--accounts", roster)
    assert result.returncode == 0, result.stderr
    report = json.loads((tmp_path / "out/audit.json").read_text())
    assert report["batch"]["quarantined"] == 0
    assert "| M | 3.00 | 4.00 | 4.00 | 0.00 | 0 |" in (tmp_path / "out/audit.md").read_text()


def test_threshold_exit_still_commits_and_replay_regenerates_report(tmp_path, day1):
    result = run(tmp_path, day1)
    assert result.returncode == 2 and "exceeds 5%" in result.stderr
    assert "60.00%" in (tmp_path / "out/audit.md").read_text()
    replay = run(tmp_path, day1, "--max-quarantine-pct", "60")
    assert replay.returncode == 0 and "skipped replay" in replay.stdout
    report = json.loads((tmp_path / "out/audit.json").read_text())
    assert report["batch"]["skipped"] and not report["batch"]["threshold_exceeded"]


def test_report_failure_can_be_retried_without_double_posting(tmp_path, day1):
    blocker = tmp_path / "out"
    blocker.write_text("occupied")
    assert run(tmp_path, day1).returncode == 1
    blocker.unlink()
    assert "skipped replay" in run(tmp_path, day1).stdout
    with closing(sqlite3.connect(tmp_path / "ops.db")) as db:
        assert db.execute("SELECT COUNT(*) FROM transactions").fetchone() == (4,)


def test_report_cannot_replace_input(tmp_path, day1):
    (tmp_path / "out").mkdir()
    source = tmp_path / "out/audit.json"
    source.write_bytes(day1.read_bytes())
    result = run(tmp_path, source)
    assert result.returncode == 1 and source.read_bytes() == day1.read_bytes()
    assert not (tmp_path / "ops.db").exists()


def test_missing_file_returns_actionable_error(tmp_path):
    result = run(tmp_path, "missing.csv")
    assert result.returncode == 1
    assert "missing.csv" in result.stderr and "Traceback" not in result.stderr
