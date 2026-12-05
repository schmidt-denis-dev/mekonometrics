"""Strict Pydantic data contracts for the Mekonometrics ingestion pipeline.

This module acts as the data gatekeeper:
- `TargetConfig` / `TargetsFile` validate `targets.yaml` on startup so typos or
  missing metadata fail immediately before any scraping begins.
- `RawRecord` enforces a uniform metadata envelope + JSON-serializable payload
  for every item yielded by any connector before it reaches PostgreSQL.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_COUNTRY_RE = re.compile(r"^[a-z]{2}$")


def _normalize_slug(value: str, field_name: str) -> str:
    normalized = value.strip().lower()
    if not _SLUG_RE.match(normalized):
        raise ValueError(
            f"{field_name} must be a lowercase slug (a-z, 0-9, '_', '-'), got {value!r}"
        )
    return normalized


class TargetConfig(BaseModel):
    """Validated configuration for a single scrape target from targets.yaml."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    id: str = Field(..., min_length=1, description="Unique target identifier.")
    connector: str = Field(..., min_length=1, description="Registered connector name.")
    country: str = Field(
        ...,
        min_length=2,
        max_length=2,
        description="2-letter ISO-style country code (e.g. 'vn', 'th').",
    )
    city: str = Field(..., min_length=1, description="Normalized city slug (e.g. 'danang').")
    vertical: str = Field(..., min_length=1, description="Market vertical (e.g. 'rentals').")
    params: dict[str, Any] = Field(
        default_factory=dict,
        description="Connector-specific parameters (e.g. start URL, pagination limits).",
    )
    enabled: bool = Field(
        default=True,
        description="Set to false to temporarily skip this target without deleting it.",
    )

    @field_validator("id", "connector", "city", "vertical")
    @classmethod
    def _validate_slug_fields(cls, value: str, info: Any) -> str:
        return _normalize_slug(value, info.field_name)

    @field_validator("country")
    @classmethod
    def _validate_country(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not _COUNTRY_RE.match(normalized):
            raise ValueError(
                f"country must be a 2-letter alphabetic code (e.g. 'vn'), got {value!r}"
            )
        return normalized


class TargetsFile(BaseModel):
    """Root schema for ingestion/config/targets.yaml."""

    model_config = ConfigDict(extra="forbid")

    targets: list[TargetConfig] = Field(..., min_length=1)

    @model_validator(mode="after")
    def _validate_unique_target_ids(self) -> TargetsFile:
        seen: set[str] = set()
        duplicates: list[str] = []
        for target in self.targets:
            if target.id in seen:
                duplicates.append(target.id)
            seen.add(target.id)
        if duplicates:
            raise ValueError(f"Duplicate target id(s) in targets.yaml: {sorted(set(duplicates))}")
        return self


class RawRecord(BaseModel):
    """Universal metadata envelope every connector must emit for each scraped item."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, frozen=True)

    run_id: str = Field(..., min_length=1, description="Unique identifier for the ingestion run.")
    connector: str = Field(..., min_length=1, description="Connector that produced this record.")
    target_id: str = Field(..., min_length=1, description="TargetConfig.id that triggered the run.")
    country: str = Field(..., min_length=2, max_length=2, description="2-letter country code.")
    city: str = Field(..., min_length=1, description="Normalized city slug.")
    vertical: str = Field(..., min_length=1, description="Market vertical.")
    source_item_id: str = Field(
        ...,
        min_length=1,
        description="Stable item identifier on the source platform for deduplication.",
    )
    scraped_at_utc: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timezone-aware UTC timestamp of when the item was scraped.",
    )
    raw_payload: dict[str, Any] = Field(
        ...,
        description="Raw JSON-serializable payload extracted from the source.",
    )

    @field_validator("connector", "target_id", "city", "vertical")
    @classmethod
    def _validate_slug_fields(cls, value: str, info: Any) -> str:
        return _normalize_slug(value, info.field_name)

    @field_validator("country")
    @classmethod
    def _validate_country(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not _COUNTRY_RE.match(normalized):
            raise ValueError(
                f"country must be a 2-letter alphabetic code (e.g. 'vn'), got {value!r}"
            )
        return normalized

    @field_validator("scraped_at_utc")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scraped_at_utc must be timezone-aware (UTC).")
        return value.astimezone(timezone.utc)

    @field_validator("raw_payload")
    @classmethod
    def _ensure_json_serializable(cls, value: dict[str, Any]) -> dict[str, Any]:
        if not value:
            raise ValueError("raw_payload must not be empty.")
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"raw_payload must be valid JSON-serializable data: {exc}") from exc
        return value

    @classmethod
    def from_target(
        cls,
        target: TargetConfig,
        *,
        run_id: str,
        source_item_id: str,
        raw_payload: dict[str, Any],
        scraped_at_utc: datetime | None = None,
    ) -> RawRecord:
        """Build a RawRecord directly from a TargetConfig so metadata never drifts."""
        return cls(
            run_id=run_id,
            connector=target.connector,
            target_id=target.id,
            country=target.country,
            city=target.city,
            vertical=target.vertical,
            source_item_id=source_item_id,
            scraped_at_utc=scraped_at_utc or datetime.now(timezone.utc),
            raw_payload=raw_payload,
        )


def load_targets(config_path: str | Path, *, only_enabled: bool = True) -> list[TargetConfig]:
    """Load and validate targets.yaml immediately on startup."""
    import yaml

    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"Targets config file not found: {path}")

    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    if data is None:
        raise ValueError(f"Targets config file is empty: {path}")

    parsed = TargetsFile.model_validate(data)
    if only_enabled:
        return [t for t in parsed.targets if t.enabled]
    return parsed.targets
