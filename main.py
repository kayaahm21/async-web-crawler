"""
main.py — Interactive CLI for the Concurrent Web Crawler & Search Engine

Usage
-----
    python main.py

Commands
--------
    index [url] [depth] [hit_rate] [queue_cap] [max_urls]
                          Start crawling.  If arguments are omitted the
                          CLI will prompt for each one interactively.
    search <query>        Search indexed pages for <query>.
    status                Show crawl progress and backpressure state.
    stop                  Gracefully stop the running indexer.
    clear                 Stop indexer, delete database, start fresh.
    help                  Show available commands.
    exit / quit           Shut down the program.

The CLI remains responsive during indexing — you can run `search` or
`status` at any time because the indexer runs as a background asyncio
task and SQLite uses WAL mode for concurrent read/write access.
"""

import asyncio
import functools
import sys
import os
import signal
from typing import List, Optional, Tuple

import db
from crawler import Crawler
from search import search


# ──────────────────────────────────────────────────────────────────────
# CLI colours (ANSI — works on modern terminals including Windows 10+)
# ──────────────────────────────────────────────────────────────────────

BOLD = "\033[1m"
DIM = "\033[2m"
GREEN = "\033[92m"
CYAN = "\033[96m"
YELLOW = "\033[93m"
RED = "\033[91m"
MAGENTA = "\033[95m"
RESET = "\033[0m"

BANNER = f"""
{CYAN}{BOLD}╔══════════════════════════════════════════════════════════════╗
║         ⚡  Concurrent Web Crawler & Search Engine  ⚡       ║
╚══════════════════════════════════════════════════════════════╝{RESET}
{DIM}  Type 'help' for available commands.{RESET}
"""

HELP_TEXT = f"""
{BOLD}Available commands:{RESET}
  {GREEN}index [url] [depth] [hit_rate] [queue_cap] [max_urls]{RESET}
                          Start crawling.  Omit arguments for interactive mode.
  {GREEN}search <query>{RESET}        Search indexed pages for <query>.
  {GREEN}status{RESET}                Show indexing progress and backpressure info.
  {GREEN}stop{RESET}                  Gracefully stop the running indexer.
  {GREEN}clear{RESET}                 Stop indexer, delete database, start fresh.
  {GREEN}help{RESET}                  Show this help message.
  {GREEN}exit{RESET} / {GREEN}quit{RESET}           Shut down the program.
"""


class CLI:
    """Interactive async CLI controller."""

    def __init__(self) -> None:
        self._crawler: Optional[Crawler] = None
        self._crawl_task: Optional[asyncio.Task] = None
        self._running = True

    async def run(self) -> None:
        """Main loop: read user input and dispatch commands."""
        # Initialise the database on startup.
        db.init_db()

        print(BANNER)

        loop = asyncio.get_running_loop()

        while self._running:
            try:
                # Read input in an executor so we don't block the
                # event loop — this is what lets search/status work
                # while the indexer is running.
                # pyre-ignore[6]: Pyre's stub for run_in_executor is overly strict.
                line = await loop.run_in_executor(
                    None, functools.partial(input, f"{CYAN}crawler>{RESET} ")
                )
            except (EOFError, KeyboardInterrupt):
                print()
                await self._cmd_exit()
                break

            line = line.strip()
            if not line:
                continue

            parts = line.split(maxsplit=1)
            cmd = parts[0].lower()
            args = parts[1] if len(parts) > 1 else ""

            try:
                if cmd == "index":
                    await self._cmd_index(args)
                elif cmd == "search":
                    await self._cmd_search(args)
                elif cmd == "status":
                    await self._cmd_status()
                elif cmd == "stop":
                    await self._cmd_stop()
                elif cmd == "clear":
                    await self._cmd_clear()
                elif cmd in ("help", "?"):
                    print(HELP_TEXT)
                elif cmd in ("exit", "quit"):
                    await self._cmd_exit()
                else:
                    print(f"{RED}Unknown command: {cmd}.  Type 'help' for usage.{RESET}")
            except Exception as exc:
                print(f"{RED}Error: {exc}{RESET}")

    # ──────────────────────────────────────────────────────────────────
    # Command handlers
    # ──────────────────────────────────────────────────────────────────

    async def _cmd_index(self, args: str) -> None:
        """
        Start (or resume) the indexer.

        Supports two modes:
          - Inline:      index <url> <depth> [hit_rate] [queue_cap] [max_urls]
          - Interactive:  index   (prompts for each parameter)
        """
        if self._crawl_task is not None and not self._crawl_task.done():
            print(f"{YELLOW}⚠  An indexer is already running.  "
                  f"Use 'stop' first.{RESET}")
            return

        parts = args.split()
        loop = asyncio.get_running_loop()

        if len(parts) >= 2:
            # ---------- Inline mode ----------
            url = parts[0]
            try:
                depth = int(parts[1])
            except ValueError:
                print(f"{RED}Depth must be an integer.{RESET}")
                return
            if depth < 0:
                print(f"{RED}Depth must be non-negative.{RESET}")
                return

            hit_rate = 5.0
            queue_cap = 1000
            max_urls = 0

            if len(parts) >= 3:
                try:
                    hit_rate = float(parts[2])
                    if hit_rate <= 0:
                        raise ValueError
                except ValueError:
                    print(f"{RED}Hit rate must be a positive number.{RESET}")
                    return
            if len(parts) >= 4:
                try:
                    queue_cap = int(parts[3])
                    if queue_cap <= 0:
                        raise ValueError
                except ValueError:
                    print(f"{RED}Queue capacity must be a positive integer.{RESET}")
                    return
            if len(parts) >= 5:
                try:
                    max_urls = int(parts[4])
                    if max_urls < 0:
                        raise ValueError
                except ValueError:
                    print(f"{RED}Max URLs must be a non-negative integer.{RESET}")
                    return
        else:
            # ---------- Interactive mode ----------
            try:
                url = await self._prompt_str(loop, "  Origin URL: ", required=True)
                depth = await self._prompt_int(loop, f"  Max Depth [{CYAN}2{RESET}]: ", default=2, minimum=0)
                hit_rate = await self._prompt_float(loop, f"  Hit Rate (req/s) [{CYAN}5.0{RESET}]: ", default=5.0, minimum=0.01)
                queue_cap = await self._prompt_int(loop, f"  Queue Capacity [{CYAN}1000{RESET}]: ", default=1000, minimum=1)
                max_urls = await self._prompt_int(loop, f"  Max URLs (0=unlimited) [{CYAN}0{RESET}]: ", default=0, minimum=0)
            except (EOFError, KeyboardInterrupt):
                print(f"\n{YELLOW}Cancelled.{RESET}")
                return

        # Validate URL scheme.
        if not url.startswith(("http://", "https://")):
            print(f"{RED}URL must start with http:// or https://{RESET}")
            return

        # Check for pending items from a previous interrupted crawl.
        pending = db.pending_count()
        if pending > 0:
            print(f"{YELLOW}⚡ Found {pending} pending items from a "
                  f"previous crawl.  Resuming…{RESET}")

        self._crawler = Crawler(
            origin=url,
            max_depth=depth,
            max_workers=10,
            queue_size=queue_cap,
            hit_rate=hit_rate,
            max_urls=max_urls,
        )
        self._crawl_task = asyncio.create_task(self._run_crawler())
        max_urls_str = str(max_urls) if max_urls > 0 else "unlimited"
        print(f"{GREEN}▶  Indexing started: {url}  "
              f"(depth={depth}, rate={hit_rate} req/s, "
              f"queue={queue_cap}, max_urls={max_urls_str}){RESET}")

    # ── Interactive prompt helpers ────────────────────────────────────

    @staticmethod
    async def _prompt_str(
        loop: asyncio.AbstractEventLoop, prompt: str, *, required: bool = False,
    ) -> str:
        """Prompt for a string value, re-prompting while blank if required."""
        while True:
            # pyre-ignore[6]
            value = await loop.run_in_executor(
                None, functools.partial(input, prompt)
            )
            value = value.strip()
            if value or not required:
                return value
            print(f"{RED}  A value is required.{RESET}")

    @staticmethod
    async def _prompt_int(
        loop: asyncio.AbstractEventLoop,
        prompt: str, *, default: int, minimum: int = 0,
    ) -> int:
        """Prompt for an integer with a default and minimum constraint."""
        while True:
            # pyre-ignore[6]
            raw = await loop.run_in_executor(
                None, functools.partial(input, prompt)
            )
            raw = raw.strip()
            if not raw:
                return default
            try:
                value = int(raw)
                if value < minimum:
                    raise ValueError
                return value
            except ValueError:
                print(f"{RED}  Please enter an integer >= {minimum}.{RESET}")

    @staticmethod
    async def _prompt_float(
        loop: asyncio.AbstractEventLoop,
        prompt: str, *, default: float, minimum: float = 0.0,
    ) -> float:
        """Prompt for a float with a default and minimum constraint."""
        while True:
            # pyre-ignore[6]
            raw = await loop.run_in_executor(
                None, functools.partial(input, prompt)
            )
            raw = raw.strip()
            if not raw:
                return default
            try:
                value = float(raw)
                if value < minimum:
                    raise ValueError
                return value
            except ValueError:
                print(f"{RED}  Please enter a number >= {minimum}.{RESET}")

    async def _run_crawler(self) -> None:
        """Wrapper that catches completion/cancellation/errors."""
        try:
            assert self._crawler is not None
            await self._crawler.run()
            stats = self._crawler.stats
            print(
                f"\n{GREEN}✔  Indexing complete!  "
                f"{stats.pages_crawled} pages crawled, "
                f"{stats.pages_failed} failed, "
                f"in {stats.elapsed:.1f}s.{RESET}"
            )
        except asyncio.CancelledError:
            print(f"\n{YELLOW}⏹  Indexer stopped gracefully.{RESET}")
        except Exception as exc:
            print(f"\n{RED}✖  Indexer error: {exc}{RESET}")

    async def _cmd_search(self, args: str) -> None:
        """
        Run a search query against the indexed pages.

        Usage: search <query>
        """
        query = args.strip().strip('"').strip("'")
        if not query:
            print(f"{RED}Usage: search <query>{RESET}")
            return

        results: List[Tuple[str, str, int]] = await search(query)

        if not results:
            print(f"{YELLOW}No results found for '{query}'.{RESET}")
            return

        print(f"\n{BOLD}Found {len(results)} result(s) for "
              f"'{query}':{RESET}\n")
        print(f"  {BOLD}{'#':<4} {'Depth':<6} {'Origin URL':<40} "
              f"{'Matched URL'}{RESET}")
        print(f"  {'─'*4} {'─'*5} {'─'*40} {'─'*40}")

        for i, (url, origin_url, depth) in enumerate(results, 1):
            # Truncate long URLs for display.
            origin_disp = (origin_url[:37] + "...") if len(origin_url) > 40 else origin_url
            print(f"  {CYAN}{i:<4}{RESET} {depth:<6} {DIM}{origin_disp:<40}{RESET} {url}")

        print()

    async def _cmd_status(self) -> None:
        """Display current crawl status and backpressure info."""
        if self._crawler is None or not self._crawler.stats.is_running:
            total_pages = db.page_count()
            pending = db.pending_count()
            print(f"\n{BOLD}System Status{RESET}")
            print(f"  Indexer:        {DIM}not running{RESET}")
            print(f"  Total pages:    {total_pages}")
            if pending > 0:
                print(f"  Pending (DB):   {YELLOW}{pending} (resumable){RESET}")
            print()
            return

        assert self._crawler is not None
        s = self._crawler.stats
        q = self._crawler._queue
        queue_usage = q.qsize()
        queue_max = q.maxsize
        fill_pct = (queue_usage / queue_max * 100) if queue_max > 0 else 0

        # Backpressure indicator.
        if fill_pct >= 90:
            bp_status = f"{RED}HIGH{RESET} — queue nearly full, producers are throttled"
        elif fill_pct >= 50:
            bp_status = f"{YELLOW}MODERATE{RESET} — queue filling up"
        else:
            bp_status = f"{GREEN}LOW{RESET} — plenty of capacity"

        max_urls_str = (
            str(self._crawler.max_urls)
            if self._crawler.max_urls > 0
            else "unlimited"
        )

        print(f"\n{BOLD}Indexer Status{RESET}")
        print(f"  Running:        {GREEN}yes{RESET}  ({s.elapsed:.1f}s elapsed)")
        print(f"  Pages crawled:  {s.pages_crawled}")
        print(f"  Pages failed:   {s.pages_failed}")
        print(f"  Active workers: {s.active_workers} / {self._crawler.max_workers}")
        print(f"  Queue depth:    {queue_usage} / {queue_max}  "
              f"({fill_pct:.0f}% full)")
        print(f"  Backpressure:   {bp_status}")
        print(f"  Hit Rate:       {self._crawler.hit_rate} req/s per worker")
        print(f"  Max URLs:       {max_urls_str}")
        print()

    async def _cmd_stop(self) -> None:
        """Gracefully stop the running indexer."""
        if self._crawl_task is None or self._crawl_task.done():
            print(f"{YELLOW}No indexer is currently running.{RESET}")
            return

        print(f"{YELLOW}Stopping indexer…{RESET}")
        assert self._crawler is not None
        await self._crawler.stop()
        self._crawl_task.cancel()
        try:
            await self._crawl_task
        except asyncio.CancelledError:
            pass

    async def _cmd_clear(self) -> None:
        """
        Stop the indexer (if running), delete the database and its
        WAL/SHM sidecar files, and reinitialize a fresh empty database.
        """
        # 1. Gracefully stop the indexer if it is running.
        if self._crawl_task is not None and not self._crawl_task.done():
            print(f"{YELLOW}Stopping indexer before clearing…{RESET}")
            await self._cmd_stop()

        # 2 & 3 & 4. Delete DB files and reinitialize.
        db.reset_database()
        self._crawler = None
        self._crawl_task = None

        # 5. Confirmation.
        print(f"{GREEN}Database cleared. You can start a new index.{RESET}")

    async def _cmd_exit(self) -> None:
        """Shut down everything."""
        if self._crawl_task is not None and not self._crawl_task.done():
            print(f"{YELLOW}Stopping indexer before exit…{RESET}")
            await self._cmd_stop()
        self._running = False
        print(f"{DIM}Goodbye!{RESET}")


# ──────────────────────────────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────────────────────────────

def main() -> None:
    # Enable ANSI colours on Windows.
    if sys.platform == "win32":
        os.system("")  # Enables VT100 escape processing on Win10+.

    cli = CLI()
    try:
        asyncio.run(cli.run())
    except KeyboardInterrupt:
        print(f"\n{DIM}Interrupted — goodbye!{RESET}")


if __name__ == "__main__":
    main()
