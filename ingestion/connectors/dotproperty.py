"""Dot Property Vietnam rental listings connector (raw-layer HTML extractor).

Follows Mekonometrics' immutable raw-layer principle:
- Extracts raw listing fields from `<article class="listing-snippet">` cards
  with zero currency conversion or numeric casting (handled downstream in dbt).
- Supports polite pagination (`max_pages`, `delay_seconds`) via `targets.yaml`.
- Uses Dot Property's `data-uuid` attribute as the stable `source_item_id`.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Iterator
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup, Tag

from ingestion.connectors.base import BaseConnector
from ingestion.core.contracts import RawRecord, TargetConfig

logger = logging.getLogger(__name__)


def _page_url(base_url: str, page: int) -> str:
    if page <= 1:
        return base_url
    parsed = urlparse(base_url)
    params = dict(parse_qsl(parsed.query, keep_blank_values=True))
    params["page"] = str(page)
    return urlunparse(parsed._replace(query=urlencode(params)))


def _clean_text(el: Tag | None) -> str | None:
    if el is None:
        return None
    text = " ".join(el.get_text(" ", strip=True).split())
    return text or None


def _extract_source_item_id(card: Tag, url: str | None, fallback_seed: str) -> str:
    uuid = card.get("data-uuid") or card.get("data-id")
    if uuid and str(uuid).strip():
        return str(uuid).strip()
    if url:
        slug = urlparse(url).path.rstrip("/").rsplit("/", maxsplit=1)[-1]
        if slug:
            return slug
    digest = hashlib.sha256(fallback_seed.encode("utf-8")).hexdigest()[:16]
    return f"dp_{digest}"


def _parse_card(card: Tag, base_url: str) -> tuple[str, dict[str, Any]] | None:
    link = card.select_one("a[href*='/ads/'], a[href]")
    href = link.get("href") if link else None
    url = urljoin(base_url, str(href)) if href else None

    title_el = card.select_one("div.text-2xl[title], div.text-2xl")
    title_raw = (
        str(title_el.get("title")).strip()
        if title_el and title_el.get("title")
        else _clean_text(title_el)
    )

    location_img = card.select_one("img[src*='location']")
    location_raw = (
        _clean_text(location_img.find_parent("div"))
        if location_img and location_img.find_parent("div")
        else None
    )

    price_raw = _clean_text(card.select_one("div.text-3xl"))
    price_period_raw = _clean_text(card.select_one("div.text-xl"))

    specs: dict[str, str | None] = {
        "bedrooms_raw": None,
        "bathrooms_raw": None,
        "area_raw": None,
        "property_type_raw": None,
    }
    for li in card.select("ul li"):
        img = li.select_one("img[src]")
        if not img:
            continue
        src = str(img.get("src", "")).lower()
        val = _clean_text(li)
        if "bed" in src:
            specs["bedrooms_raw"] = val
        elif "bathtub" in src or "bath" in src:
            specs["bathrooms_raw"] = val
        elif "resize" in src or "area" in src:
            specs["area_raw"] = val
        elif "home" in src or "building" in src:
            specs["property_type_raw"] = val

    facilities_raw = [
        text
        for li in card.select("ul.facilities li")
        if (text := _clean_text(li)) is not None
    ]
    description_raw = _clean_text(card.select_one("div.line-clamp-4, div.line-clamp-3"))

    if not url and not title_raw and not price_raw:
        return None

    item_id = _extract_source_item_id(
        card=card,
        url=url,
        fallback_seed=f"{title_raw}|{price_raw}|{location_raw}",
    )
    payload: dict[str, Any] = {
        "extraction_method": "html_listing_snippet",
        "url": url,
        "title_raw": title_raw,
        "location_raw": location_raw,
        "price_raw": price_raw,
        "price_period_raw": price_period_raw,
        **specs,
        "facilities_raw": facilities_raw,
        "description_raw": description_raw,
    }
    return item_id, payload


class DotPropertyConnector(BaseConnector):
    """Scrapes Dot Property rental search pages into raw JSONB records."""

    name = "dotproperty"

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
            cards = soup.select("article.listing-snippet")

            new_on_page = 0
            for card in cards:
                parsed = _parse_card(card, url)
                if parsed is None:
                    continue
                item_id, payload = parsed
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
