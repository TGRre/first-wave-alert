"""IMS official RSS forecast alerts client (no API key required)."""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Optional
from xml.sax.saxutils import unescape

import httpx

from src.clients.http_utils import build_http_client, request_with_retry
from src.models import RSSWarning

logger = logging.getLogger(__name__)

DEFAULT_IMS_RSS_URLS: tuple[str, ...] = (
    "https://ims.gov.il/sites/default/files/ims_data/rss/alert/rssAlert_general_country_he.xml",
    "https://ims.gov.il/sites/default/files/ims_data/rss/alert/rssAlert_general_country_en.xml",
)

# Includes both Hebrew spelling variants (שיטפונות / שטפונות) and English terms
FLOOD_ALERT_TERMS: tuple[str, ...] = (
    "שיטפונות",
    "שיטפון",
    "שטפונות",
    "שטפון",
    "flash flood",
    "flood",
)

_HTML_TAG_RE = re.compile(r"<[^>]+>")


@dataclass(frozen=True)
class RSSFeedItem:
    title: str
    description: str
    link: Optional[str] = None


class IMSRSSClient:
    """Fetches and matches official IMS RSS warnings against stream region keywords."""

    def __init__(
        self,
        *,
        feed_urls: tuple[str, ...] = DEFAULT_IMS_RSS_URLS,
        timeout: float = 15.0,
        max_retries: int = 2,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self.feed_urls = feed_urls
        self.max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or build_http_client(timeout=timeout)
        self._cached_items: Optional[list[RSSFeedItem]] = None

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "IMSRSSClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def clear_cache(self) -> None:
        """Clear cached RSS feed items so the next call fetches fresh feeds."""
        self._cached_items = None

    def fetch_items(self) -> list[RSSFeedItem]:
        """Fetch and parse all configured IMS RSS feeds (cached per client instance)."""
        if self._cached_items is not None:
            return self._cached_items

        items: list[RSSFeedItem] = []
        for url in self.feed_urls:
            try:
                response = request_with_retry(
                    self._client,
                    "GET",
                    url,
                    max_retries=self.max_retries,
                )
                response.raise_for_status()
                parsed = parse_rss_xml(response.text)
                items.extend(parsed)
                logger.debug("Parsed %d RSS items from %s", len(parsed), url)
            except Exception as exc:
                logger.warning("Failed to fetch/parse IMS RSS feed %s: %s", url, exc)

        self._cached_items = items
        return items

    def check_flood_warning(self, region_keywords: list[str]) -> RSSWarning:
        """Check whether any active IMS alert mentions flash floods AND a stream region keyword."""
        if not region_keywords:
            return RSSWarning(active=False)

        items = self.fetch_items()
        return match_flood_warning(items, region_keywords)


def parse_rss_xml(xml_text: str) -> list[RSSFeedItem]:
    """Parse RSS 2.0 or Atom XML text into a list of RSSFeedItem records."""
    if not xml_text or not xml_text.strip():
        return []

    try:
        root = ET.fromstring(xml_text.strip())
    except ET.ParseError as exc:
        logger.warning("IMS RSS XML parse error: %s", exc)
        return []

    items: list[RSSFeedItem] = []
    # Match both standard RSS <item> and Atom <entry> regardless of XML namespace
    for elem in root.iter():
        tag = _local_tag(elem.tag)
        if tag not in ("item", "entry"):
            continue
        title = _clean_text(_find_child_text(elem, "title"))
        description = _clean_text(
            _find_child_text(elem, "description")
            or _find_child_text(elem, "summary")
            or _find_child_text(elem, "content")
        )
        link = _find_child_text(elem, "link") or None
        if title or description:
            items.append(RSSFeedItem(title=title, description=description, link=link))

    return items


def match_flood_warning(items: list[RSSFeedItem], region_keywords: list[str]) -> RSSWarning:
    """Return an active RSSWarning if an item matches both a flood term and a region keyword."""
    normalized_keywords = [kw.strip().lower() for kw in region_keywords if kw and kw.strip()]
    if not normalized_keywords:
        return RSSWarning(active=False)

    for item in items:
        combined = f"{item.title} {item.description}".lower()
        has_flood_term = any(term in combined for term in FLOOD_ALERT_TERMS)
        if not has_flood_term:
            continue

        for orig_kw, norm_kw in zip(region_keywords, normalized_keywords):
            if norm_kw in combined:
                return RSSWarning(
                    active=True,
                    matched_title=item.title or item.description[:140],
                    matched_keyword=orig_kw,
                    link=item.link,
                )

    return RSSWarning(active=False)


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1].lower()
    return tag.lower()


def _find_child_text(elem: ET.Element, target_tag: str) -> str:
    for child in elem:
        if _local_tag(child.tag) == target_tag:
            if child.text and child.text.strip():
                return child.text.strip()
            href = child.attrib.get("href")
            if target_tag == "link" and href:
                return href.strip()
    return ""


def _clean_text(text: str) -> str:
    if not text:
        return ""
    stripped = _HTML_TAG_RE.sub(" ", unescape(text))
    return " ".join(stripped.split())
