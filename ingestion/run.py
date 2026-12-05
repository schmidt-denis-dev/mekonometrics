"""Main entrypoint for the Mekonometrics ingestion pipeline.

Wires together:
- `core/contracts.py` (loads & validates `targets.yaml` on startup)
- `core/http.py`      (shared resilient HTTP client)
- `connectors/`       (connector registry & platform extractors)
- `core/loader.py`    (batch PostgreSQL raw-layer loader)
- `core/alerts.py`    (Telegram pulse checks & crash/0-row warnings)

Usage:
    uv run python -m ingestion.run
    uv run python -m ingestion.run --connector fx_api
    uv run python -m ingestion.run --target vn_fx_usd --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from ingestion.connectors import get_connector
from ingestion.core.alerts import notify_run_summary, notify_target_warning
from ingestion.core.contracts import TargetConfig, load_targets
from ingestion.core.http import HttpClient
from ingestion.core.loader import PostgresRawLoader

logger = logging.getLogger("ingestion.run")

DEFAULT_CONFIG_PATH = Path("ingestion/config/targets.yaml")


def _load_dotenv(path: Path = Path(".env")) -> None:
    """Populate os.environ from a local .env file without overriding existing env vars."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)


def _generate_run_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"


def _filter_targets(
    targets: list[TargetConfig],
    *,
    target_ids: list[str] | None,
    connector_name: str | None,
) -> list[TargetConfig]:
    selected = targets
    if connector_name:
        wanted = connector_name.strip().lower()
        selected = [t for t in selected if t.connector == wanted]
    if target_ids:
        wanted_ids = {tid.strip().lower() for tid in target_ids}
        selected = [t for t in selected if t.id in wanted_ids]
    return selected


def run_pipeline(
    *,
    config_path: Path = DEFAULT_CONFIG_PATH,
    target_ids: list[str] | None = None,
    connector_name: str | None = None,
    batch_size: int = 500,
    max_pages_override: int | None = None,
    dry_run: bool = False,
    enable_alerts: bool = True,
) -> int:
    """Execute the ingestion run and return a process exit code (0 = ok, 1 = failures)."""
    run_id = _generate_run_id()
    logger.info("Starting ingestion run %s (dry_run=%s)", run_id, dry_run)

    # 1. Fail fast on invalid targets.yaml before opening network or DB connections
    all_targets = load_targets(config_path, only_enabled=True)
    targets = _filter_targets(
        all_targets,
        target_ids=target_ids,
        connector_name=connector_name,
    )
    if not targets:
        logger.warning("No enabled targets matched the given filters.")
        return 0

    if max_pages_override is not None:
        if max_pages_override < 1:
            raise ValueError("--max-pages must be >= 1")
        targets = [
            t.model_copy(update={"params": {**t.params, "max_pages": max_pages_override}})
            for t in targets
        ]
        logger.info("Overriding max_pages=%d for %d target(s)", max_pages_override, len(targets))

    loader = None if dry_run else PostgresRawLoader(batch_size=batch_size)
    results: dict[str, int] = {}
    failed_targets: list[str] = []

    # 2. Run each target with fault isolation so one crash never blocks the rest
    with HttpClient() as http:
        for target in targets:
            logger.info(
                "Running target=%s connector=%s (%s/%s/%s)",
                target.id,
                target.connector,
                target.country,
                target.city,
                target.vertical,
            )
            try:
                connector = get_connector(target.connector, http_client=http)
                records = connector.fetch(target, run_id=run_id)

                if dry_run:
                    count = sum(1 for _ in records)
                    logger.info("[dry-run] %s yielded %d valid records", target.id, count)
                else:
                    assert loader is not None
                    count = loader.load(target.connector, records)

                results[target.id] = count

                if count == 0:
                    logger.warning("Target %s returned 0 rows.", target.id)
                    if enable_alerts and not dry_run:
                        notify_target_warning(
                            target.id,
                            "0 rows returned (possible layout or API change)",
                            run_id=run_id,
                        )
            except Exception as exc:
                logger.exception("Target %s crashed: %s", target.id, exc)
                failed_targets.append(target.id)
                results[target.id] = 0
                if enable_alerts and not dry_run:
                    notify_target_warning(
                        target.id,
                        f"CRASHED ({type(exc).__name__}: {exc})",
                        run_id=run_id,
                    )

    # 3. Pulse-check summary
    logger.info("Finished run %s | results=%s | failed=%s", run_id, results, failed_targets)
    if enable_alerts and not dry_run:
        notify_run_summary(results, run_id=run_id)

    return 1 if failed_targets else 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run Mekonometrics raw-layer ingestion.")
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Path to targets.yaml (default: ingestion/config/targets.yaml).",
    )
    parser.add_argument(
        "--target",
        action="append",
        dest="targets",
        help="Run only the specified target id (repeatable).",
    )
    parser.add_argument(
        "--connector",
        help="Run only targets using the specified connector name (e.g. fx_api).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="PostgreSQL batch insert size (default: 500).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Override params.max_pages for all selected targets (useful for backfills).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and validate records without writing to PostgreSQL or sending alerts.",
    )
    parser.add_argument(
        "--no-alerts",
        action="store_true",
        help="Disable Telegram notifications for this run.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    _load_dotenv()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = _build_parser().parse_args(argv)
    return run_pipeline(
        config_path=args.config,
        target_ids=args.targets,
        connector_name=args.connector,
        batch_size=args.batch_size,
        max_pages_override=args.max_pages,
        dry_run=args.dry_run,
        enable_alerts=not args.no_alerts,
    )


if __name__ == "__main__":
    sys.exit(main())
