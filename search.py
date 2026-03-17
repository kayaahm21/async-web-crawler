"""
search.py — Async-friendly search module

Wraps the database search so it can be called from the async event
loop without blocking it.  The actual SQL query runs inside a
thread-pool executor.
"""

import asyncio
from typing import List, Tuple

import db


async def search(
    query: str,
    db_path: str = db.DEFAULT_DB_PATH,
) -> List[Tuple[str, str, int]]:
    """
    Search the crawled pages for *query* (simple text match on URL
    and title).

    This is safe to call while the indexer is writing — SQLite WAL
    mode ensures readers never block writers and vice-versa.

    Returns a list of (url, origin_url, depth) triples sorted by
    depth ascending.
    """
    loop = asyncio.get_running_loop()

    # Run the blocking DB call in the default executor (thread pool)
    # so the event loop stays responsive for CLI input and other tasks.
    results = await loop.run_in_executor(
        None,
        db.search_pages,
        query,
        db_path,
    )
    return results
