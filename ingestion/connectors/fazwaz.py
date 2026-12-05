"""FazWaz rental listings connector (raw-layer HTML / JSON-LD extractor).

Follows Mekonometrics' immutable raw-layer principle:
- Extracts raw listing fields and/or JSON-LD payloads with zero currency
  conversion or text cleaning (handled downstream in dbt).
- Supports polite pagination (`max_pages`, `delay_seconds`) via `targets.yaml`.
- Derives a stable `source_item_id` per listing for within-run deduplication
  and cross-run SCD Type 2 price tracking.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from collections.abc import Iterator
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup, Tag

from ingestion.connectors.base import BaseConnector
from ingestion.core.contracts import RawRecord, TargetConfig

logger = logging.getLogger(__name__)

_UNIT_ID_RE = re.compile(r"(?:^|[-_/])(u\d{4,})(?:$|[-_/?#])", re.IGNORECASE)
_LISTING_TYPES = {
    "RealEstateListing",
    "Apartment",
    "House",
    "Residence",
    "SingleFamilyResidence",
    "Accommodation",
    "Product",
    "Offer",
}


def _page_url(base_url: str, page: int) -> str:
    if page <= 1:
        return base_url
    parsed = urlparse(base_url)
    params = dict(parse_qsl(parsed.query, keep_blank_values=True))
    params["page"] = str(page)
    return urlunparse(parsed._replace(query=urlencode(params)))


def _extract_source_item_id(
    *,
    explicit_id: str | None = None,
    url: str | None = None,
    fallback_seed: str = "",
) -> str:
    if explicit_id and explicit_id.strip():
        return explicit_id.strip()

    if url:
        match = _UNIT_ID_RE.search(url)
        if match:
            return match.group(1).lower()
        slug = urlparse(url).path.rstrip("/").rsplit("/", maxsplit=1)[-1]
        if slug:
            return slug

    digest = hashlib.sha256(fallback_seed.encode("utf-8")).hexdigest()[:16]
    return f"fw_{digest}"


def _extract_from_json_ld(soup: BeautifulSoup, base_url: str) -> list[tuple[str, dict[str, Any]]]:
    """Extract listings from <script type='application/ld+json'> blocks if present."""
    results: list[tuple[str, dict[str, Any]]] = []

    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw_text = script.string or script.get_text()
        if not raw_text or not raw_text.strip():
            continue
        try:
            data = json.loads(raw_text)
        except json.JSONDecodeError:
            continue

        blocks = data if isinstance(data, list) else [data]
        for block in blocks:
            if not isinstance(block, dict):
                continue

            # Unwrap @graph if present
            nodes = block.get("@graph", [block])
            if not isinstance(nodes, list):
                nodes = [block]

            for node in nodes:
                if not isinstance(node, dict):
                    continue
                node_type = node.get("@type")

                if node_type == "ItemList" and isinstance(node.get("itemListElement"), list):
                    for entry in node["itemListElement"]:
                        if not isinstance(entry, dict):
                            continue
                        item = entry.get("item") if isinstance(entry.get("item"), dict) else entry
                        url = item.get("url") or entry.get("url")
                        if url:
                            url = urljoin(base_url, str(url))
                        item_id = _extract_source_item_id(
                            explicit_id=str(item.get("sku") or item.get("@id") or ""),
                            url=url,
                            fallback_seed=json.dumps(item, sort_keys=True),
                        )
                        results.append(
                            (
                                item_id,
                                {
                                    "extraction_method": "json_ld_item_list",
                                    "url": url,
                                    "json_ld": item,
                                },
                            )
                        )
                elif node_type in _LISTING_TYPES:
                    url = node.get("url")
                    if url:
                        url = urljoin(base_url, str(url))
                    item_id = _extract_source_item_id(
                        explicit_id=str(node.get("sku") or node.get("@id") or ""),
                        url=url,
                        fallback_seed=json.dumps(node, sort_keys=True),
                    )
                    results.append(
                        (
                            item_id,
                            {
                                "extraction_method": "json_ld",
                                "url": url,
                                "json_ld": node,
                            },
                        )
                    )

    return results


def _first_text(card: Tag, selectors: tuple[str, ...]) -> str | None:
    for selector in selectors:
        el = card.select_one(selector)
        if el:
            text = " ".join(el.get_text(" ", strip=True).split())
            if text:
                return text
    return None


def _extract_from_html_cards(soup: BeautifulSoup, base_url: str) -> list[tuple[str, dict[str, Any]]]:
    """Fallback HTML card parser preserving raw text fields for dbt."""
    cards: list[Tag] = []
    for selector in (
        ".result-search__item",
        "[data-unit-id]",
        "[data-property-id]",
        ".property-card",
        "article",
    ):
        found = soup.select(selector)
        if found:
            cards = found
            break

    results: list[tuple[str, dict[str, Any]]] = []
    for card in cards:
        link = card.select_one("a[href*='/property-for-rent/'], a[href*='/unit/'], a[href]")
        href = link.get("href") if link else None
        url = urljoin(base_url, str(href)) if href else None

        explicit_id = (
            card.get("data-unit-id")
            or card.get("data-property-id")
            or card.get("data-id")
            or card.get("id")
        )
        title = _first_text(
            card,
            (".unit-name", ".property-title", "h2", "h3", "a[title]"),
        )
        price_raw = _first_text(
            card,
            (".price-tag", ".unit-price", ".price", "[class*='price']"),
        )
        location_raw = _first_text(
            card,
            (".location-unit", ".property-location", ".location", "[class*='location']"),
        )
        specs_raw = [
            " ".join(el.get_text(" ", strip=True).split())
            for el in card.select(".info-tooltip, .unit-info li, .amenities-list li, [class*='spec']")
            if el.get_text(strip=True)
        ]

        # Skip non-listing container nodes that have neither a URL nor price/title
        if not url and not title and not price_raw:
            continue

        payload: dict[str, Any] = {
            "extraction_method": "html_card",
            "url": url,
            "title_raw": title,
            "price_raw": price_raw,
            "location_raw": location_raw,
            "specs_raw": specs_raw,
        }
        item_id = _extract_source_item_id(
            explicit_id=str(explicit_id) if explicit_id else None,
            url=url,
            fallback_seed=f"{title}|{price_raw}|{location_raw}",
        )
        results.append((item_id, payload))

    return results


class FazWazConnector(BaseConnector):
    """Scrapes FazWaz property-for-rent search pages into raw JSONB records."""

    name = "fazwaz"

    def fetch(self, target: TargetConfig, run_id: str) -> Iterator[RawRecord]:
        base_url = target.params.get("url")
        if not base_url or not isinstance(base_url, str):
            raise ValueError(f"Target {target.id!r} requires a 'params.url' string.")

        max_pages = int(target.params.get("max_pages", 3))
        delay_seconds = float(target.params.get("delay_seconds", 1.5))

        seen_ids: set[str] = set()

        for page in range(1, max_pages + 1):
            url = _page_url(base_url, page)
            logger.info("Fetching %s (page %d/%d): %s", target.id, page, max_pages, url)

            html = self.http.get_text(url)
            soup = BeautifulSoup(html, "html.parser")

            extracted = _extract_from_json_ld(soup, url)
            if not extracted:
                extracted = _extract_from_html_cards(soup, url)

            new_on_page = 0
            for item_id, payload in extracted:
                if item_id in seen_ids:
                    continue
                seen_ids.add(item_id)
                new_on_page += 1

                payload["source_page_url"] = url
                payload["page_number"] = page
                if district := target.params.get("district"):
                    payload["target_district"] = str(district)

                yield RawRecord.from_target(
                    target,
                    run_id=run_id,
                    source_item_id=item_id,
                    raw_payload=payload,
                )

            logger.info("Target %s page %d yielded %d new listings.", target.id, page, new_on_page)
            if new_on_page == 0:
                break

            if page < max_pages and delay_seconds > 0:
                time.sleep(delay_seconds)
