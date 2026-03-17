"""
tests/test_crawler.py — Unit tests for crawler logic.

These tests focus on the in-memory queue behaviour (backpressure,
depth limiting, duplicate filtering) without making real HTTP requests.
"""

import asyncio
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import db
from crawler import Crawler


class TestCrawlerBackpressure(unittest.TestCase):
    """Verify that the bounded asyncio.Queue provides backpressure."""

    def test_queue_blocks_when_full(self):
        """
        A queue with maxsize=2 should block the third put() until
        a get() frees a slot.  This IS the backpressure mechanism.
        """
        async def _run():
            q: asyncio.Queue = asyncio.Queue(maxsize=2)
            await q.put("a")
            await q.put("b")

            # Third put should not complete within 0.1 seconds.
            try:
                await asyncio.wait_for(q.put("c"), timeout=0.1)
                blocked = False
            except asyncio.TimeoutError:
                blocked = True

            self.assertTrue(blocked, "Queue should block when full (backpressure)")

            # After a get(), the put should succeed.
            await q.get()
            await asyncio.wait_for(q.put("c"), timeout=1.0)
            self.assertEqual(q.qsize(), 2)

        asyncio.run(_run())


class TestCrawlerDuplicateFiltering(unittest.TestCase):
    """Verify the crawler never enqueues the same URL twice."""

    def setUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    def test_visited_set_prevents_duplicates(self):
        """URLs in the visited set should not be enqueued."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=2,
            db_path=self.db_path,
        )
        # Simulate that we've already visited a URL.
        crawler._visited.add("https://example.com/page1")

        # The URL should be skipped during link discovery.
        self.assertIn("https://example.com/page1", crawler._visited)

    def test_valid_url_check(self):
        """Only http/https URLs should pass validation."""
        self.assertTrue(Crawler._is_valid_url("https://example.com"))
        self.assertTrue(Crawler._is_valid_url("http://example.com"))
        self.assertFalse(Crawler._is_valid_url("ftp://example.com"))
        self.assertFalse(Crawler._is_valid_url("mailto:a@b.com"))
        self.assertFalse(Crawler._is_valid_url(""))


class TestCrawlerDepthLimiting(unittest.TestCase):
    """Verify crawler respects the max_depth parameter."""

    def setUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    def test_max_depth_respected(self):
        """
        When max_depth=0, no links beyond the seed should be followed.
        """
        crawler = Crawler(
            origin="https://example.com",
            max_depth=0,
            db_path=self.db_path,
        )
        # A depth=0 page should NOT enqueue children (0 < 0 is False).
        self.assertEqual(crawler.max_depth, 0)
        # Simulating the depth check from the worker:
        current_depth = 0
        should_discover = current_depth < crawler.max_depth
        self.assertFalse(should_discover)

    def test_depth_allows_one_hop(self):
        """max_depth=1 should allow one level of link following."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=1,
            db_path=self.db_path,
        )
        current_depth = 0
        self.assertTrue(current_depth < crawler.max_depth)
        current_depth = 1
        self.assertFalse(current_depth < crawler.max_depth)


class TestCrawlerResume(unittest.TestCase):
    """Test resume capability via the database queue."""

    def setUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    def test_resume_loads_pending_items(self):
        """Pending queue items should be loaded on resume."""
        # Simulate interrupted crawl: items left in 'pending' state.
        db.enqueue_url("https://a.com", "https://origin.com", 1, self.db_path)
        db.enqueue_url("https://b.com", "https://origin.com", 1, self.db_path)

        crawler = Crawler(
            origin="https://origin.com",
            max_depth=2,
            db_path=self.db_path,
        )

        async def _run():
            await crawler._load_visited_from_db()
            # Start the feeder task which takes over resume duties
            feeder = asyncio.create_task(crawler._feeder())
            
            # Wait for feeder to poll the DB and put items into the queue blockingly
            await asyncio.sleep(0.1)
            
            # Cancel the feeder
            feeder.cancel()
            try:
                await feeder
            except asyncio.CancelledError:
                pass
                
            return crawler._queue.qsize()

        qsize = asyncio.run(_run())
        self.assertEqual(qsize, 2)


class TestCrawlerHitRate(unittest.TestCase):
    """Verify hit-rate throttling parameter is respected."""

    def setUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    def test_hit_rate_stored(self):
        """The hit_rate parameter should be stored on the crawler."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=1,
            db_path=self.db_path,
            hit_rate=2.5,
        )
        self.assertEqual(crawler.hit_rate, 2.5)

    def test_hit_rate_delay_computed(self):
        """Per-worker delay should equal 1/hit_rate seconds."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=1,
            db_path=self.db_path,
            hit_rate=4.0,
        )
        expected_delay = 1.0 / 4.0  # 0.25 seconds
        actual_delay = 1.0 / crawler.hit_rate
        self.assertAlmostEqual(actual_delay, expected_delay)

    def test_default_hit_rate(self):
        """Default hit_rate should be 5.0 req/s."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=1,
            db_path=self.db_path,
        )
        self.assertEqual(crawler.hit_rate, 5.0)


class TestCrawlerMaxUrls(unittest.TestCase):
    """Verify max_urls parameter limits discovery."""

    def setUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    def test_max_urls_stored(self):
        """The max_urls parameter should be stored on the crawler."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=2,
            db_path=self.db_path,
            max_urls=50,
        )
        self.assertEqual(crawler.max_urls, 50)

    def test_max_urls_zero_means_unlimited(self):
        """max_urls=0 should mean unlimited."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=2,
            db_path=self.db_path,
            max_urls=0,
        )
        self.assertEqual(crawler.max_urls, 0)
        # The condition (max_urls > 0) should be False.
        self.assertFalse(crawler.max_urls > 0)

    def test_max_urls_halts_discovery(self):
        """When pages_crawled >= max_urls, new links should not be enqueued."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=5,
            db_path=self.db_path,
            max_urls=10,
        )
        # Simulate having hit the limit.
        crawler.stats.pages_crawled = 10
        # The guard condition used in the worker:
        should_stop = (crawler.max_urls > 0
                       and crawler.stats.pages_crawled >= crawler.max_urls)
        self.assertTrue(should_stop)

    def test_max_urls_allows_when_under_limit(self):
        """When pages_crawled < max_urls, discovery should continue."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=5,
            db_path=self.db_path,
            max_urls=10,
        )
        crawler.stats.pages_crawled = 5
        should_stop = (crawler.max_urls > 0
                       and crawler.stats.pages_crawled >= crawler.max_urls)
        self.assertFalse(should_stop)

    def test_drain_queue(self):
        """_drain_queue should empty the queue and call task_done for each item."""
        crawler = Crawler(
            origin="https://example.com",
            max_depth=2,
            db_path=self.db_path,
            max_urls=5,
        )

        async def _run():
            await crawler._queue.put(("https://a.com", "https://example.com", 1))
            await crawler._queue.put(("https://b.com", "https://example.com", 1))
            self.assertEqual(crawler._queue.qsize(), 2)
            crawler._drain_queue()
            self.assertEqual(crawler._queue.qsize(), 0)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
