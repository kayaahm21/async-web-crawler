"""
db.py — SQLite3 Database Layer (WAL Mode)

Provides all database operations for the web crawler:
  • Page storage (crawled results)
  • Queue persistence (for resume-on-crash)
  • Search queries (concurrent reads via WAL)

Each public function opens its own connection so that calls from
different threads/executor tasks never share a connection object
(sqlite3 connections are NOT thread-safe).
"""

import sqlite3
import os
from typing import List, Tuple, Optional

# Default database file lives next to this module.
DEFAULT_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crawler.db")


# ---------------------------------------------------------------------------
# Schema bootstrap
# ---------------------------------------------------------------------------

_SCHEMA_SQL = """
-- Stores every successfully crawled page.
CREATE TABLE IF NOT EXISTS pages (
    url         TEXT PRIMARY KEY,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    title       TEXT,
    content     TEXT,
    crawled_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Persistent crawl queue — enables resume after interruption.
-- status: 'pending' | 'in_progress' | 'done' | 'failed'
CREATE TABLE IF NOT EXISTS queue (
    url         TEXT PRIMARY KEY,
    origin_url  TEXT    NOT NULL,
    depth       INTEGER NOT NULL,
    status      TEXT    NOT NULL DEFAULT 'pending'
);

-- Speed up text-match searches on url and title columns.
CREATE INDEX IF NOT EXISTS idx_pages_url   ON pages(url);
CREATE INDEX IF NOT EXISTS idx_pages_title ON pages(title);

-- Speed up queue lookups by status.
CREATE INDEX IF NOT EXISTS idx_queue_status ON queue(status);
"""


def _connect(db_path: str = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """
    Open a new SQLite connection with WAL mode enabled.

    WAL (Write-Ahead Logging) allows readers and a single writer to
    operate concurrently without blocking each other — this is what
    makes it possible to run `search` queries while the indexer is
    actively writing new pages.
    """
    conn = sqlite3.connect(db_path, timeout=20.0)
    # Enable WAL mode for concurrent read/write access.
    conn.execute("PRAGMA journal_mode=WAL;")
    # Return rows as tuples (default), but we could switch to Row.
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: str = DEFAULT_DB_PATH) -> None:
    """Create the schema if it doesn't already exist."""
    conn = _connect(db_path)
    try:
        conn.executescript(_SCHEMA_SQL)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Page operations
# ---------------------------------------------------------------------------

def insert_page(
    url: str,
    origin_url: str,
    depth: int,
    title: str = "",
    content: str = "",
    db_path: str = DEFAULT_DB_PATH,
) -> bool:
    """
    Insert a crawled page.  Uses INSERT OR IGNORE so duplicate URLs
    are silently skipped (the URL column is the PRIMARY KEY).
    Returns True if the row was actually inserted.
    """
    conn = _connect(db_path)
    try:
        cursor = conn.execute(
            "INSERT OR IGNORE INTO pages (url, origin_url, depth, title, content) "
            "VALUES (?, ?, ?, ?, ?)",
            (url, origin_url, depth, title, content),
        )
        conn.commit()
        result = cursor.rowcount > 0
    finally:
        conn.close()
    return result


def is_visited(url: str, db_path: str = DEFAULT_DB_PATH) -> bool:
    """Check whether a URL has already been crawled (exists in `pages`)."""
    conn = _connect(db_path)
    try:
        row = conn.execute("SELECT 1 FROM pages WHERE url = ?", (url,)).fetchone()
        result = row is not None
    finally:
        conn.close()
    return result


def page_count(db_path: str = DEFAULT_DB_PATH) -> int:
    """Return total number of crawled pages."""
    conn = _connect(db_path)
    try:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM pages").fetchone()
        cnt: int = row["cnt"]
    finally:
        conn.close()
    return cnt


# ---------------------------------------------------------------------------
# Queue operations  (resume capability)
# ---------------------------------------------------------------------------

def enqueue_url(
    url: str,
    origin_url: str,
    depth: int,
    db_path: str = DEFAULT_DB_PATH,
) -> bool:
    """
    Add a URL to the persistent queue with status 'pending'.
    Returns True if inserted (ignores duplicates).
    """
    conn = _connect(db_path)
    try:
        cursor = conn.execute(
            "INSERT OR IGNORE INTO queue (url, origin_url, depth, status) "
            "VALUES (?, ?, ?, 'pending')",
            (url, origin_url, depth),
        )
        conn.commit()
        result = cursor.rowcount > 0
    finally:
        conn.close()
    return result


def enqueue_urls_bulk(
    items: List[Tuple[str, str, int]],
    db_path: str = DEFAULT_DB_PATH,
) -> int:
    """
    Bulk-insert many (url, origin_url, depth) tuples into the queue.
    Returns the number of rows actually inserted.
    """
    conn = _connect(db_path)
    try:
        cursor = conn.executemany(
            "INSERT OR IGNORE INTO queue (url, origin_url, depth, status) "
            "VALUES (?, ?, ?, 'pending')",
            items,
        )
        conn.commit()
        count = cursor.rowcount
    finally:
        conn.close()
    return count


def get_pending_queue_items(
    limit: int = 500,
    db_path: str = DEFAULT_DB_PATH,
) -> List[Tuple[str, str, int]]:
    """
    Fetch up to `limit` pending items and atomically mark them
    'in_progress' so no other worker picks them up.
    Returns list of (url, origin_url, depth).
    """
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT url, origin_url, depth FROM queue "
            "WHERE status = 'pending' LIMIT ?",
            (limit,),
        ).fetchall()
        if rows:
            urls = [r["url"] for r in rows]
            placeholders = ",".join("?" for _ in urls)
            conn.execute(
                f"UPDATE queue SET status = 'in_progress' "
                f"WHERE url IN ({placeholders})",
                urls,
            )
            conn.commit()
        result = [(r["url"], r["origin_url"], r["depth"]) for r in rows]
    finally:
        conn.close()
    return result


def mark_queue_done(url: str, db_path: str = DEFAULT_DB_PATH) -> None:
    """Mark a queue item as completed."""
    conn = _connect(db_path)
    try:
        conn.execute("UPDATE queue SET status = 'done' WHERE url = ?", (url,))
        conn.commit()
    finally:
        conn.close()


def mark_queue_failed(url: str, db_path: str = DEFAULT_DB_PATH) -> None:
    """Mark a queue item as failed (e.g. network error)."""
    conn = _connect(db_path)
    try:
        conn.execute("UPDATE queue SET status = 'failed' WHERE url = ?", (url,))
        conn.commit()
    finally:
        conn.close()


def reset_in_progress(db_path: str = DEFAULT_DB_PATH) -> int:
    """
    On startup / resume, reset any 'in_progress' items back to 'pending'
    so they will be retried.  Returns the number of rows reset.
    """
    conn = _connect(db_path)
    try:
        cursor = conn.execute(
            "UPDATE queue SET status = 'pending' WHERE status = 'in_progress'"
        )
        conn.commit()
        count = cursor.rowcount
    finally:
        conn.close()
    return count


def pending_count(db_path: str = DEFAULT_DB_PATH) -> int:
    """Return the number of pending items in the queue."""
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM queue WHERE status = 'pending'"
        ).fetchone()
        cnt: int = row["cnt"]
    finally:
        conn.close()
    return cnt


def clear_queue(db_path: str = DEFAULT_DB_PATH) -> None:
    """Remove all completed/failed queue entries (housekeeping)."""
    conn = _connect(db_path)
    try:
        conn.execute("DELETE FROM queue WHERE status IN ('done', 'failed')")
        conn.commit()
    finally:
        conn.close()


def reset_database(db_path: str = DEFAULT_DB_PATH) -> None:
    """
    Delete the database file and its WAL/SHM sidecar files, then
    reinitialize a fresh, empty database.

    This is safe to call even if the files do not exist yet.
    """
    # Remove the main database and its WAL-mode sidecar files.
    for suffix in ("", "-wal", "-shm"):
        path = db_path + suffix
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    # Recreate a clean database with the schema.
    init_db(db_path)


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------

def search_pages(
    query: str,
    db_path: str = DEFAULT_DB_PATH,
) -> List[Tuple[str, str, int]]:
    """
    Simple text-match search: returns all pages where the query string
    appears in the URL or the page title.

    Returns a list of (url, origin_url, depth) triples.

    This runs a read-only SELECT — thanks to WAL mode it will NOT
    block or be blocked by concurrent writes from the indexer.
    """
    conn = _connect(db_path)
    try:
        like_pattern = f"%{query}%"
        rows = conn.execute(
            "SELECT url, origin_url, depth FROM pages "
            "WHERE url LIKE ? OR title LIKE ? "
            "ORDER BY depth ASC",
            (like_pattern, like_pattern),
        ).fetchall()
        result = [(r["url"], r["origin_url"], r["depth"]) for r in rows]
    finally:
        conn.close()
    return result
