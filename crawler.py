"""
crawler.py — Asynchronous Web Crawler with Backpressure

Architecture
------------
                         ┌──────────────┐
   seed URL ───────────▶ │  asyncio.Queue │ (bounded – maxsize)
                         │  (backpressure)│
                         └──────┬───────┘
                                │  .get()
                 ┌──────────────┼──────────────┐
                 ▼              ▼              ▼
            ┌────────┐    ┌────────┐    ┌────────┐
            │Worker 1│    │Worker 2│ …  │Worker N│   (N = max_workers)
            └───┬────┘    └───┬────┘    └───┬────┘
                │             │             │
                ▼             ▼             ▼
          fetch + parse ──▶ new links ──▶ queue.put()
                                           ▲
                         blocks here if queue is full
                         (BACKPRESSURE — producers slow
                          down to match consumer pace)

Backpressure explained
----------------------
The `asyncio.Queue` is created with a *maxsize*.  When the queue is
full, `await queue.put(item)` suspends the calling coroutine until a
worker removes an item via `queue.get()`.  This naturally throttles
link discovery: if workers are slow (e.g. waiting for HTTP responses),
the producer side slows down too, preventing unbounded memory growth.

Duplicate prevention
--------------------
A process-local `set` (`self._visited`) tracks every URL we have
enqueued or crawled.  On resume, the set is pre-populated from the
database so we never re-crawl a page.

Resume capability
-----------------
Before shutdown the remaining in-memory queue is flushed to the
`queue` table.  On next startup, `resume()` reloads those items.
"""

import asyncio
import functools
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, Set, Tuple
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError
from urllib.parse import urlparse

import db
from html_parser import parse_html


class CrawlerStats:
    """Mutable statistics container shared across workers."""

    def __init__(self) -> None:
        self.pages_crawled: int = 0
        self.pages_failed: int = 0
        self.active_workers: int = 0
        self.start_time: float = 0.0
        self.is_running: bool = False

    @property
    def elapsed(self) -> float:
        if self.start_time == 0:
            return 0.0
        return time.time() - self.start_time


class Crawler:
    """
    Async web crawler.

    Parameters
    ----------
    origin : str
        Starting URL.
    max_depth : int
        Maximum hop distance from the origin.
    max_workers : int
        Number of concurrent fetch tasks (limits concurrency).
    queue_size : int
        Maximum items in the in-memory queue (backpressure knob).
    db_path : str
        Path to the SQLite database file.
    request_timeout : int
        HTTP request timeout in seconds.
    hit_rate : float
        Maximum requests per second per worker (rate limiting).
    max_urls : int
        Maximum number of URLs to visit before stopping.  0 = unlimited.
    """

    def __init__(
        self,
        origin: str,
        max_depth: int,
        max_workers: int = 10,
        queue_size: int = 1000,
        db_path: str = db.DEFAULT_DB_PATH,
        request_timeout: int = 5,
        hit_rate: float = 5.0,
        max_urls: int = 0,
    ) -> None:
        self.origin = origin
        self.max_depth = max_depth
        self.max_workers = max_workers
        self.queue_size = queue_size
        self.db_path = db_path
        self.request_timeout = request_timeout
        self.hit_rate = hit_rate
        self.max_urls = max_urls

        # Bounded async queue — provides backpressure.
        # Items are (url, origin_url, depth) tuples.
        self._queue: asyncio.Queue[Tuple[str, str, int]] = asyncio.Queue(maxsize=queue_size)

        # In-memory visited set for O(1) duplicate checks.
        self._visited: Set[str] = set()

        # Public statistics object.
        self.stats = CrawlerStats()

        # Thread-pool executor for blocking I/O (HTTP fetches + DB writes).
        self._executor = ThreadPoolExecutor(max_workers=max_workers + 2)

        # Create an SSL context that does not verify certificates —
        # many sites have misconfigured certs and we don't want to
        # skip them entirely during a crawl.
        self._ssl_ctx = ssl.create_default_context()
        self._ssl_ctx.check_hostname = False
        self._ssl_ctx.verify_mode = ssl.CERT_NONE

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """
        Main entry point — seeds the queue and runs workers until the
        crawl is complete or the task is cancelled.
        """
        db.init_db(self.db_path)

        # Pre-populate visited set from the DB so we skip already-crawled URLs.
        await self._load_visited_from_db()

        loop = asyncio.get_running_loop()

        # Reset any in_progress items back to pending (if interrupted mid-crawl)
        await loop.run_in_executor(
            self._executor,
            db.reset_in_progress, self.db_path,
        )

        # Seed the queue with the origin URL
        if self.origin not in self._visited:
            self._visited.add(self.origin)
            await loop.run_in_executor(
                self._executor,
                db.enqueue_url,
                self.origin, self.origin, 0, self.db_path,
            )

        self.stats.is_running = True
        self.stats.start_time = time.time()

        feeder = asyncio.create_task(self._feeder())

        # Spawn N worker tasks.
        workers = [
            asyncio.create_task(self._worker(i))
            for i in range(self.max_workers)
        ]

        try:
            # Poll for completion instead of queue.join(), since items
            # transit through the DB before entering the queue.
            while True:
                await asyncio.sleep(0.5)

                if self.max_urls > 0 and self.stats.pages_crawled >= self.max_urls:
                    self._drain_queue()
                    if self.stats.active_workers == 0:
                        break

                if self._queue.empty() and self.stats.active_workers == 0:
                    pending = await loop.run_in_executor(
                        self._executor, db.pending_count, self.db_path
                    )
                    if pending == 0:
                        break

        except asyncio.CancelledError:
            # Graceful shutdown — persist remaining queue items.
            await self._flush_queue_to_db()
            raise
        finally:
            feeder.cancel()
            try:
                await feeder
            except asyncio.CancelledError:
                pass
            # Cancel all workers and wait for them to finish.
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            self.stats.is_running = False
            self._executor.shutdown(wait=False)
            self._executor.shutdown(wait=False)

    async def stop(self) -> None:
        """Gracefully stop: persist remaining queue to DB."""
        await self._flush_queue_to_db()

    async def _feeder(self) -> None:
        """
        Continuously poll the DB for pending URLs and feed them into the bounded
        in-memory async queue. This provides natural backpressure and separates
        publishers (DB enqueue) from consumers (queue get).
        """
        loop = asyncio.get_running_loop()
        # Fetch fewer items at once to avoid grabbing too many if queue_size is small.
        # Max out at queue_size to ensure we don't hold them outside the queue too long.
        fetch_limit = max(1, self.queue_size)

        while True:
            try:
                if self.max_urls > 0 and self.stats.pages_crawled >= self.max_urls:
                    break

                items = await loop.run_in_executor(
                    self._executor,
                    db.get_pending_queue_items, fetch_limit, self.db_path,
                )

                if not items:
                    await asyncio.sleep(0.5)
                    continue

                for item in items:
                    item_url: str = str(item[0])
                    item_origin: str = str(item[1])
                    item_depth: int = int(item[2])
                    if item_url not in self._visited:
                        self._visited.add(item_url)
                    # This blocks if the memory queue is full, effectively backpressuring
                    # the feeder so it stays in sync with the consumer workers.
                    await self._queue.put((item_url, item_origin, item_depth))

            except asyncio.CancelledError:
                return
            except Exception:
                await asyncio.sleep(1.0)

    # ------------------------------------------------------------------
    # Worker
    # ------------------------------------------------------------------

    async def _worker(self, worker_id: int) -> None:
        """
        Continuously pull URLs from the queue and process them.

        Each worker:
          1. Gets a (url, origin, depth) item from the bounded queue.
          2. Sleeps to enforce the per-worker hit-rate limit.
          3. Fetches the page (in an executor — non-blocking).
          4. Parses the HTML for links and title.
          5. Stores the page in the database.
          6. Enqueues newly discovered links (if depth < max_depth and
             max_urls has not been reached).
          7. Marks the queue task as done so `queue.join()` can track
             completion.
        """
        loop = asyncio.get_running_loop()

        # Pre-compute delay from hit_rate (requests per second).
        delay = 1.0 / self.hit_rate if self.hit_rate > 0 else 0.0

        while True:
            try:
                url: str
                origin_url: str
                depth: int
                url, origin_url, depth = await self._queue.get()
            except asyncio.CancelledError:
                return

            self.stats.active_workers += 1
            try:
                # --- Rate-limit ------------------------------------------
                if delay > 0:
                    await asyncio.sleep(delay)

                # --- Max-URLs gate ---------------------------------------
                if self.max_urls > 0 and self.stats.pages_crawled >= self.max_urls:
                    # Limit reached — drain remaining items so the crawl
                    # finishes via queue.join().
                    self._drain_queue()
                    continue

                # --- Fetch ----------------------------------------------
                html, fetch_exc = await loop.run_in_executor(
                    self._executor, self._fetch, url
                )

                if html is None:
                    # Fetch failed — mark in DB and continue.
                    if fetch_exc:
                        print(f"[!] Failed {url} - Error: {fetch_exc}")
                    self.stats.pages_failed += 1
                    await loop.run_in_executor(
                        self._executor,
                        db.mark_queue_failed, url, self.db_path,
                    )
                    await asyncio.sleep(1.0)
                    continue

                # --- Parse -----------------------------------------------
                links, title, text_content = parse_html(html, url)

                # --- Store page ------------------------------------------
                await loop.run_in_executor(
                    self._executor,
                    db.insert_page,
                    url, origin_url, depth, title,
                    text_content[:5000],  # cap stored text
                    self.db_path,
                )
                await loop.run_in_executor(
                    self._executor,
                    db.mark_queue_done, url, self.db_path,
                )
                self.stats.pages_crawled += 1

                # --- Max-URLs check after crawl --------------------------
                if self.max_urls > 0 and self.stats.pages_crawled >= self.max_urls:
                    self._drain_queue()
                    continue

                # --- Discover new links ----------------------------------
                if depth < self.max_depth:
                    link: str
                    for link in links:
                        if link not in self._visited and self._is_valid_url(link):
                            # Skip if we're about to exceed max_urls.
                            if self.max_urls > 0 and len(self._visited) >= self.max_urls:
                                break

                            self._visited.add(link)

                            # Persist to DB queue. The feeder task will pick it up
                            # and add it to the memory queue. This decoupling
                            # prevents deadlocks when the queue capacity is small.
                            await loop.run_in_executor(
                                self._executor,
                                db.enqueue_url,
                                link, origin_url, depth + 1, self.db_path,
                            )
                
                # --- Mandatory Brake ---
                await asyncio.sleep(1.0)

            except asyncio.CancelledError:
                return
            except Exception as exc:
                # Catch-all: log the error but keep the worker alive.
                self.stats.pages_failed += 1
                try:
                    await loop.run_in_executor(
                        self._executor,
                        db.mark_queue_failed, url, self.db_path,
                    )
                except Exception:
                    pass
            finally:
                self.stats.active_workers -= 1
                self._queue.task_done()

    def _drain_queue(self) -> None:
        """Remove all remaining items from the queue, marking each as done."""
        while not self._queue.empty():
            try:
                self._queue.get_nowait()
                self._queue.task_done()
            except asyncio.QueueEmpty:
                break

    # ------------------------------------------------------------------
    # HTTP fetching (runs in executor — blocking I/O)
    # ------------------------------------------------------------------

    def _fetch(self, url: str) -> Tuple[Optional[str], Optional[Exception]]:
        """
        Synchronous HTTP GET.  Called via run_in_executor so the event
        loop is never blocked.
        """
        try:
            req = Request(
                url,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (compatible; PyCrawler/1.0; "
                        "+https://github.com/example/pycrawler)"
                    ),
                    "Accept": "text/html,application/xhtml+xml",
                },
            )
            with urlopen(req, timeout=self.request_timeout, context=self._ssl_ctx) as resp:
                # Only process HTML content.
                content_type = resp.headers.get("Content-Type", "")
                if "text/html" not in content_type and "xhtml" not in content_type:
                    return None, ValueError(f"Skipping non-HTML content: {content_type}")

                # Read up to 2 MB to avoid huge downloads.
                raw = resp.read(2 * 1024 * 1024)

                # Try to detect encoding from Content-Type header.
                charset = "utf-8"
                if "charset=" in content_type:
                    charset = content_type.split("charset=")[-1].split(";")[0].strip()

                try:
                    return raw.decode(charset, errors="replace"), None
                except (LookupError, UnicodeDecodeError):
                    return raw.decode("utf-8", errors="replace"), None

        except (
            URLError, HTTPError, OSError, ValueError,
            TimeoutError, socket.timeout,
        ) as exc:
            return None, exc

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _is_valid_url(url: str) -> bool:
        """Basic URL validation — only crawl http/https."""
        parsed = urlparse(url)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)

    @staticmethod
    def _load_visited_urls(db_path: str) -> Set[str]:
        """Load all crawled URLs from the database (blocking)."""
        conn = db._connect(db_path)
        try:
            rows = conn.execute("SELECT url FROM pages").fetchall()
            result: Set[str] = {r["url"] for r in rows}
        finally:
            conn.close()
        return result

    async def _load_visited_from_db(self) -> None:
        """Pre-populate the in-memory visited set from already-crawled pages."""
        loop = asyncio.get_running_loop()

        # pyre-ignore[6]: Pyre's stub for run_in_executor is overly strict.
        visited: Set[str] = await loop.run_in_executor(
            self._executor,
            lambda: Crawler._load_visited_urls(self.db_path),
        )
        self._visited.update(visited)



    async def _flush_queue_to_db(self) -> None:
        """
        Drain the in-memory queue and persist any remaining items to
        the database so they can be resumed later.
        """
        items = []
        while not self._queue.empty():
            try:
                item = self._queue.get_nowait()
                items.append(item)
                self._queue.task_done()
            except asyncio.QueueEmpty:
                break

        if items:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                self._executor,
                db.enqueue_urls_bulk,
                items, self.db_path,
            )
