"""
tests/test_parser.py — Unit tests for the HTML parser.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from html_parser import parse_html


class TestParser(unittest.TestCase):
    """Tests for parser.parse_html()."""

    # ── Link extraction ───────────────────────────────────────────────

    def test_extract_absolute_links(self):
        html = '<a href="https://example.com/page1">Link 1</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertIn("https://example.com/page1", links)

    def test_extract_relative_links(self):
        html = '<a href="/about">About</a>'
        links, _, _ = parse_html(html, "https://base.com/page")
        self.assertIn("https://base.com/about", links)

    def test_resolve_relative_path(self):
        html = '<a href="../other">Other</a>'
        links, _, _ = parse_html(html, "https://base.com/dir/page")
        self.assertIn("https://base.com/other", links)

    def test_deduplicate_links(self):
        html = (
            '<a href="https://example.com">1</a>'
            '<a href="https://example.com">2</a>'
        )
        links, _, _ = parse_html(html, "https://base.com")
        self.assertEqual(links.count("https://example.com"), 1)

    def test_strips_fragments(self):
        html = '<a href="https://example.com/page#section">Link</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertIn("https://example.com/page", links)
        # Should NOT contain the fragment version.
        self.assertNotIn("https://example.com/page#section", links)

    # ── Filtering non-HTTP schemes ────────────────────────────────────

    def test_filters_mailto(self):
        html = '<a href="mailto:test@example.com">Email</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertEqual(len(links), 0)

    def test_filters_javascript(self):
        html = '<a href="javascript:void(0)">Click</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertEqual(len(links), 0)

    def test_filters_tel(self):
        html = '<a href="tel:+1234567890">Call</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertEqual(len(links), 0)

    def test_filters_fragment_only(self):
        html = '<a href="#">Top</a>'
        links, _, _ = parse_html(html, "https://base.com")
        self.assertEqual(len(links), 0)

    # ── Title extraction ──────────────────────────────────────────────

    def test_extract_title(self):
        html = "<html><head><title>My Page Title</title></head></html>"
        _, title, _ = parse_html(html, "https://base.com")
        self.assertEqual(title, "My Page Title")

    def test_no_title(self):
        html = "<html><body>Hello</body></html>"
        _, title, _ = parse_html(html, "https://base.com")
        self.assertEqual(title, "")

    def test_title_with_whitespace(self):
        html = "<title>  Spaced   Title  </title>"
        _, title, _ = parse_html(html, "https://base.com")
        # Inner whitespace is preserved; only leading/trailing is stripped.
        self.assertEqual(title, "Spaced   Title")

    # ── Text content ──────────────────────────────────────────────────

    def test_extract_text(self):
        html = "<p>Hello World</p>"
        _, _, text = parse_html(html, "https://base.com")
        self.assertIn("Hello World", text)

    def test_skips_script_content(self):
        html = "<script>var x = 1;</script><p>Visible</p>"
        _, _, text = parse_html(html, "https://base.com")
        self.assertNotIn("var x", text)
        self.assertIn("Visible", text)

    def test_skips_style_content(self):
        html = "<style>body { color: red; }</style><p>Visible</p>"
        _, _, text = parse_html(html, "https://base.com")
        self.assertNotIn("color", text)

    # ── Complex document ──────────────────────────────────────────────

    def test_complex_html(self):
        html = """
        <!DOCTYPE html>
        <html>
        <head><title>Complex Page</title></head>
        <body>
            <nav>
                <a href="/home">Home</a>
                <a href="/about">About</a>
                <a href="mailto:x@y.com">Contact</a>
                <a href="https://external.com/page#top">External</a>
            </nav>
            <script>alert('hi');</script>
            <p>Main content here.</p>
        </body>
        </html>
        """
        links, title, text = parse_html(html, "https://mysite.com")

        self.assertEqual(title, "Complex Page")
        self.assertIn("https://mysite.com/home", links)
        self.assertIn("https://mysite.com/about", links)
        self.assertIn("https://external.com/page", links)
        # mailto should be filtered out.
        self.assertTrue(
            all("mailto" not in link for link in links),
            "mailto links should be filtered"
        )
        self.assertIn("Main content here.", text)
        self.assertNotIn("alert", text)


if __name__ == "__main__":
    unittest.main()
