"""Deterministic Telegram pulse-check alerts for Mekonometrics ingestion runs.

- Posts a 1-line summary when a run finishes.
- Fires an immediate warning if a connector crashes or returns 0 rows
  (catching silent HTML layout changes early).
- Gracefully no-ops if TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are unset,
  and never crashes the ingestion pipeline on Telegram API errors.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping

import httpx

logger = logging.getLogger(__name__)

TELEGRAM_API_BASE = "https://api.telegram.org"


def send_telegram(
    message: str,
    *,
    token: str | None = None,
    chat_id: str | None = None,
    timeout: float = 10.0,
) -> bool:
    """Send a plain-text message to a private Telegram chat via Bot API."""
    bot_token = token or os.getenv("TELEGRAM_BOT_TOKEN")
    target_chat = chat_id or os.getenv("TELEGRAM_CHAT_ID")
    if not bot_token or not target_chat:
        logger.debug("Telegram alert skipped (TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set).")
        return False

    url = f"{TELEGRAM_API_BASE}/bot{bot_token}/sendMessage"
    try:
        resp = httpx.post(
            url,
            json={
                "chat_id": target_chat,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=timeout,
        )
        resp.raise_for_status()
        return True
    except httpx.HTTPError as exc:
        logger.warning("Failed to send Telegram alert: %s", exc)
        return False


def _format_count(count: int) -> str:
    return f"{count} row" if count == 1 else f"{count} rows"


def notify_run_summary(results: Mapping[str, int], *, run_id: str | None = None) -> bool:
    """Send a 1-line run summary (flags any target that returned 0 rows)."""
    has_zero = any(count == 0 for count in results.values())
    prefix = "⚠️" if has_zero or not results else "✅"
    parts = [f"{target_id}: {_format_count(count)}" for target_id, count in results.items()]
    body = " | ".join(parts) if parts else "no targets ran"
    tag = f" [{run_id}]" if run_id else ""
    return send_telegram(f"{prefix}{tag} {body}")


def notify_target_warning(
    target_id: str,
    reason: str,
    *,
    run_id: str | None = None,
) -> bool:
    """Fire an immediate alert when a connector crashes or yields 0 rows."""
    tag = f" [{run_id}]" if run_id else ""
    return send_telegram(f"🚨{tag} {target_id}: {reason}")
