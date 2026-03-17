"""
parser.py — HTML Parser for Link & Title Extraction

Uses only the standard-library `html.parser.HTMLParser`.
Extracts:
  • All href attributes from <a> tags
  • The page <title> text
  • Raw visible text content (for relevancy matching)

URLs are resolved against a base URL so relative links work correctly.
Non-HTTP(S) schemes and fragment-only links are filtered out.
"""

from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse, urldefrag
from typing import List, Tuple


class LinkTitleParser(HTMLParser):
    """
    Streaming HTML parser that collects links and the page title
    in a single pass through the document.
    """

    def __init__(self, base_url: str) -> None:
        super().__init__()
        self.base_url = base_url

        # Collected results
        self.links: List[str] = []
        self.title: str = ""
        self.text_chunks: List[str] = []

        # Internal state for <title> tracking
        self._in_title = False
        self._title_parts: List[str] = []

        # Tags whose content we skip (scripts, styles, etc.)
        self._skip_tags = {"script", "style", "noscript"}
        self._skip_depth = 0

    # ----- handler overrides -----

    def handle_starttag(self, tag: str, attrs: list) -> None:
        tag = tag.lower()

        # Track tags whose content to ignore.
        if tag in self._skip_tags:
            self._skip_depth += 1
            return

        if tag == "title":
            self._in_title = True
            self._title_parts = []

        if tag == "a":
            href = dict(attrs).get("href")
            if href:
                resolved = self._resolve(href)
                if resolved:
                    self.links.append(resolved)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()

        if tag in self._skip_tags and self._skip_depth > 0:
            self._skip_depth -= 1
            return

        if tag == "title":
            self._in_title = False
            self.title = " ".join(self._title_parts).strip()

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        if self._in_title:
            self._title_parts.append(data)
        # Collect visible text for content storage.
        stripped = data.strip()
        if stripped:
            self.text_chunks.append(stripped)

    def error(self, message: str) -> None:  # pragma: no cover
        # Required override; we simply ignore parse errors.
        pass

    # ----- helpers -----

    def _resolve(self, href: str) -> str | None:
        """
        Resolve *href* against the base URL.
        Returns the cleaned absolute URL or None if it should be skipped.
        """
        # Strip leading/trailing whitespace.
        href = href.strip()

        # Skip empty hrefs, javascript:, mailto:, tel:, data:, etc.
        if not href or href.startswith("#"):
            return None

        parsed = urlparse(href)
        if parsed.scheme and parsed.scheme.lower() not in ("http", "https", ""):
            return None

        # Resolve relative URLs against the page's base URL.
        absolute = urljoin(self.base_url, href)

        # Remove the fragment (e.g. "#section") — we treat the base page
        # and the page-with-fragment as one URL.
        absolute, _fragment = urldefrag(absolute)

        return absolute

    def get_text(self) -> str:
        """Return the concatenated visible-text content of the page."""
        return " ".join(self.text_chunks)


# ---------------------------------------------------------------------------
# Public convenience function
# ---------------------------------------------------------------------------

def parse_html(html: str, base_url: str) -> Tuple[List[str], str, str]:
    """
    Parse an HTML document and return (links, title, text_content).

    Parameters
    ----------
    html : str
        Raw HTML source.
    base_url : str
        The URL of the page (used to resolve relative links).

    Returns
    -------
    links : list[str]
        Deduplicated list of absolute HTTP(S) URLs found in <a> tags.
    title : str
        The page title (empty string if none found).
    text_content : str
        Concatenated visible text of the page.
    """
    parser = LinkTitleParser(base_url)
    try:
        parser.feed(html)
    except Exception:
        # Malformed HTML should not crash the crawler.
        pass

    # Deduplicate links while preserving order.
    seen = set()
    unique_links: List[str] = []
    for link in parser.links:
        if link not in seen:
            seen.add(link)
            unique_links.append(link)

    return unique_links, parser.title, parser.get_text()
