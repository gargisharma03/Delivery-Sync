import sqlite3
from pathlib import Path

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA foreign_keys = ON;

-- 1. Tracks per-(delivery, device) sequence allocation & cumulative server acks
CREATE TABLE IF NOT EXISTS client_streams (
    delivery_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    next_seq INTEGER NOT NULL DEFAULT 1,
    last_acked_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (delivery_id, device_id)
);

-- 2. Durable transactional outbox
CREATE TABLE IF NOT EXISTS outbox (
    event_id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    assignment_version INTEGER NOT NULL,
    body_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'ACKED', 'QUARANTINED')),
    reason_code TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE (delivery_id, device_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox (status, delivery_id, seq);

-- 3. Local manifest cache + optimistic delivery view
CREATE TABLE IF NOT EXISTS local_deliveries (
    delivery_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    assignment_version INTEGER NOT NULL,
    optimistic_state TEXT NOT NULL,
    authoritative_state TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def init_db(db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    return conn