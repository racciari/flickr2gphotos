from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS photos (
    id TEXT PRIMARY KEY,
    title TEXT,
    description TEXT,
    date_taken TEXT,
    latitude REAL,
    longitude REAL,
    original_url TEXT,
    original_format TEXT,
    local_path TEXT,
    downloaded_at TEXT,
    uploaded_at TEXT,
    gphotos_media_id TEXT
);

CREATE TABLE IF NOT EXISTS albums (
    id TEXT PRIMARY KEY,
    title TEXT,
    description TEXT,
    gphotos_album_id TEXT
);

CREATE TABLE IF NOT EXISTS album_photos (
    album_id TEXT,
    photo_id TEXT,
    gp_added_at TEXT,
    PRIMARY KEY (album_id, photo_id)
);
"""


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, decl: str) -> None:
    cols = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")


def open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.executescript(SCHEMA)
    _ensure_column(conn, "album_photos", "gp_added_at", "TEXT")
    return conn
