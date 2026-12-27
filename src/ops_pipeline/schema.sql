-- Portable DDL. SQLite assigns INTEGER PRIMARY KEY on insert. A PostgreSQL
-- writer should supply run_id explicitly or use an identity column.
CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY NOT NULL,
    client TEXT NOT NULL,
    opening_cents BIGINT NOT NULL CHECK (opening_cents >= 0)
);

-- Forced replays get distinct run IDs and retain the same file digest.
CREATE TABLE IF NOT EXISTS ingest_runs (
    run_id INTEGER PRIMARY KEY,
    source_file TEXT NOT NULL,
    sha256 CHAR(64) NOT NULL CHECK (length(sha256) = 64),
    started_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    forced INTEGER NOT NULL CHECK (forced IN (0, 1)),
    header_json TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0)
);
CREATE INDEX IF NOT EXISTS digest_runs ON ingest_runs (sha256, run_id);

-- These are positive USD charges. Store cents to keep SQL sums exact.
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY NOT NULL,
    account_id TEXT NOT NULL REFERENCES accounts (account_id),
    posted_on DATE NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    balance_after_cents BIGINT NOT NULL CHECK (balance_after_cents >= 0),
    run_id INTEGER NOT NULL REFERENCES ingest_runs (run_id),
    row_number INTEGER NOT NULL,
    UNIQUE (run_id, row_number)
);
CREATE INDEX IF NOT EXISTS account_order
    ON transactions (account_id, posted_on, transaction_id);

-- Store the full field array, including extra fields and duplicate headers.
CREATE TABLE IF NOT EXISTS quarantine_rows (
    run_id INTEGER NOT NULL REFERENCES ingest_runs (run_id),
    row_number INTEGER NOT NULL,
    rejection_code TEXT NOT NULL CHECK (rejection_code IN (
        'INVALID_AMOUNT', 'BAD_DATE', 'MISSING_ACCOUNT', 'DUPLICATE_TXN',
        'SCHEMA_DRIFT', 'INVALID_BALANCE', 'INVALID_TXN_ID'
    )),
    transaction_id TEXT,
    raw_json TEXT NOT NULL,
    PRIMARY KEY (run_id, row_number)
);
