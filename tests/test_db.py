"""
tests/test_db.py — Unit tests for the database layer.
"""

import os
import sys
import tempfile
import unittest

# Ensure the project root is on the path.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import db


class TestDatabase(unittest.TestCase):
    """Tests for db.py functions."""

    def setUp(self):
        """Create a temporary database for each test."""
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self._tmp.name
        self._tmp.close()
        db.init_db(self.db_path)

    def tearDown(self):
        """Remove the temporary database."""
        try:
            os.unlink(self.db_path)
        except OSError:
            pass

    # ── WAL mode ──────────────────────────────────────────────────────

    def test_wal_mode_enabled(self):
        """Verify the database is running in WAL journal mode."""
        conn = db._connect(self.db_path)
        mode = conn.execute("PRAGMA journal_mode;").fetchone()
        conn.close()
        self.assertEqual(mode["journal_mode"], "wal")

    # ── Page operations ──────────────────────────────────────────────

    def test_insert_and_retrieve_page(self):
        """Insert a page, then verify it's reported as visited."""
        db.insert_page("https://example.com", "https://example.com", 0,
                       "Example", "Hello World", self.db_path)
        self.assertTrue(db.is_visited("https://example.com", self.db_path))

    def test_duplicate_page_ignored(self):
        """Inserting the same URL twice should be silently ignored."""
        inserted1 = db.insert_page("https://a.com", "https://a.com", 0,
                                   "A", "", self.db_path)
        inserted2 = db.insert_page("https://a.com", "https://a.com", 0,
                                   "A", "", self.db_path)
        self.assertTrue(inserted1)
        self.assertFalse(inserted2)
        self.assertEqual(db.page_count(self.db_path), 1)

    def test_is_visited_false_for_new_url(self):
        self.assertFalse(db.is_visited("https://never.com", self.db_path))

    def test_page_count(self):
        for i in range(5):
            db.insert_page(f"https://site.com/{i}", "https://site.com",
                           1, f"Page {i}", "", self.db_path)
        self.assertEqual(db.page_count(self.db_path), 5)

    # ── Search ────────────────────────────────────────────────────────

    def test_search_by_url(self):
        db.insert_page("https://example.com/python", "https://example.com",
                       0, "Home", "", self.db_path)
        results = db.search_pages("python", self.db_path)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0][0], "https://example.com/python")

    def test_search_by_title(self):
        db.insert_page("https://x.com", "https://x.com", 0,
                       "Learn Python Today", "", self.db_path)
        results = db.search_pages("Python", self.db_path)
        self.assertEqual(len(results), 1)

    def test_search_no_match(self):
        db.insert_page("https://x.com", "https://x.com", 0,
                       "Home", "", self.db_path)
        results = db.search_pages("nonexistent", self.db_path)
        self.assertEqual(len(results), 0)

    def test_search_returns_triples(self):
        db.insert_page("https://x.com/page", "https://origin.com", 2,
                       "Test Page", "", self.db_path)
        results = db.search_pages("page", self.db_path)
        url, origin, depth = results[0]
        self.assertEqual(url, "https://x.com/page")
        self.assertEqual(origin, "https://origin.com")
        self.assertEqual(depth, 2)

    # ── Queue operations (resume) ─────────────────────────────────────

    def test_enqueue_and_pending(self):
        db.enqueue_url("https://a.com", "https://a.com", 0, self.db_path)
        db.enqueue_url("https://b.com", "https://a.com", 1, self.db_path)
        self.assertEqual(db.pending_count(self.db_path), 2)

    def test_enqueue_duplicate_ignored(self):
        db.enqueue_url("https://a.com", "https://a.com", 0, self.db_path)
        inserted = db.enqueue_url("https://a.com", "https://a.com", 0,
                                  self.db_path)
        self.assertFalse(inserted)
        self.assertEqual(db.pending_count(self.db_path), 1)

    def test_get_pending_marks_in_progress(self):
        db.enqueue_url("https://a.com", "https://a.com", 0, self.db_path)
        items = db.get_pending_queue_items(10, self.db_path)
        self.assertEqual(len(items), 1)
        # Now pending count should be 0 (it's in_progress).
        self.assertEqual(db.pending_count(self.db_path), 0)

    def test_reset_in_progress(self):
        db.enqueue_url("https://a.com", "https://a.com", 0, self.db_path)
        db.get_pending_queue_items(10, self.db_path)  # marks in_progress
        reset = db.reset_in_progress(self.db_path)
        self.assertEqual(reset, 1)
        self.assertEqual(db.pending_count(self.db_path), 1)

    def test_mark_done(self):
        db.enqueue_url("https://a.com", "https://a.com", 0, self.db_path)
        db.mark_queue_done("https://a.com", self.db_path)
        self.assertEqual(db.pending_count(self.db_path), 0)

    def test_bulk_enqueue(self):
        items = [
            ("https://a.com", "https://origin.com", 1),
            ("https://b.com", "https://origin.com", 1),
            ("https://c.com", "https://origin.com", 2),
        ]
        count = db.enqueue_urls_bulk(items, self.db_path)
        self.assertEqual(count, 3)
        self.assertEqual(db.pending_count(self.db_path), 3)


if __name__ == "__main__":
    unittest.main()
