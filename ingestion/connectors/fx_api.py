"""Daily foreign exchange (FX) rates connector."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timezone

from ingestion.connectors.base import BaseConnector
from ingestion.core.contracts import RawRecord, TargetConfig

FX_API_URL = "https://open.er-api.com/v6/latest/{base_currency}"


class FxApiConnector(BaseConnector):
    """Fetches latest FX rates for a given base currency (e.g., USD -> VND)."""

    name = "fx_api"

    def fetch(self, target: TargetConfig, run_id: str) -> Iterator[RawRecord]:
        base_currency = str(target.params.get("base_currency", "USD")).upper()
        url = FX_API_URL.format(base_currency=base_currency)

        payload = self.http.get_json(url)
        if payload.get("result") != "success":
            raise RuntimeError(
                f"FX API returned non-success response for {base_currency}: {payload}"
            )

        # Build a stable item ID from base currency + API update date (UTC)
        update_unix = payload.get("time_last_update_unix")
        if isinstance(update_unix, (int, float)):
            rate_date = datetime.fromtimestamp(update_unix, tz=timezone.utc).strftime("%Y-%m-%d")
        else:
            rate_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        source_item_id = f"{base_currency}_{rate_date}"

        yield RawRecord.from_target(
            target,
            run_id=run_id,
            source_item_id=source_item_id,
            raw_payload=payload,
        )