import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

DATA = Path(__file__).resolve().parents[1] / "data"


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as connection:
        yield connection


@pytest.fixture
def day1():
    return DATA / "sample_feed.csv"


@pytest.fixture
def day2():
    return DATA / "sample_feed_day2.csv"


@pytest.fixture
def feed(tmp_path):
    def write(*rows, header="transaction_id,account_id,posted_on,amount,balance_after"):
        source = tmp_path / "billing.csv"
        source.write_text("\n".join((header, *rows)) + "\n", encoding="utf-8")
        return source

    return write
