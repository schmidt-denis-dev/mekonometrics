"""PostgreSQL raw-layer loader for Mekonometrics ingestion.

Responsibilities:
- Connects to PostgreSQL via `DATABASE_URL` (works identically for local Docker,
  Neon, or a VPS).
- Auto-creates the `raw` schema and `raw.<connector>` table if missing.
- Streams `RawRecord` iterators in fixed-size batches so memory stays flat.
- Preserves append-only history across runs while deduplicating accidental
  repeats within the same `run_id`.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable
from itertools import islice

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.core.contracts import RawRecord

logger = logging.getLogger(__name__)

RAW_SCHEMA = "raw"


def _get_database_url(dsn: str | None = None) -> str:
    url = dsn or os.getenv("DATABASE_URL")
    if not url:
        raise ValueError(
            "DATABASE_URL is not set. Add it to your .env file or pass `dsn` explicitly."
        )
    return url


def _chunked(iterable: Iterable[RawRecord], size: int) -> Iterable[list[RawRecord]]:
    iterator = iter(iterable)
    while batch := list(islice(iterator, size)):
        yield batch


class PostgresRawLoader:
    """Append-only batch loader that writes `RawRecord` items into `raw.<connector>`."""

    def __init__(self, dsn: str | None = None, *, batch_size: int = 500) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self._dsn = _get_database_url(dsn)
        self._batch_size = batch_size

    def ensure_table(self, conn: psycopg.Connection, connector: str) -> None:
        """Create `raw` schema and `raw.<connector>` table if they do not exist."""
        create_schema = sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
            sql.Identifier(RAW_SCHEMA)
        )
        create_table = sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {schema}.{table} (
                run_id          TEXT        NOT NULL,
                connector       TEXT        NOT NULL,
                target_id       TEXT        NOT NULL,
                country         TEXT        NOT NULL,
                city            TEXT        NOT NULL,
                vertical        TEXT        NOT NULL,
                source_item_id  TEXT        NOT NULL,
                scraped_at_utc  TIMESTAMPTZ NOT NULL,
                raw_payload     JSONB       NOT NULL,
                ingested_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CONSTRAINT {pk_name} UNIQUE (run_id, target_id, source_item_id)
            );
            """
        ).format(
            schema=sql.Identifier(RAW_SCHEMA),
            table=sql.Identifier(connector),
            pk_name=sql.Identifier(f"uq_{connector}_run_item"),
        )
        create_index = sql.SQL(
            """
            CREATE INDEX IF NOT EXISTS {idx_name}
            ON {schema}.{table} (scraped_at_utc DESC, city);
            """
        ).format(
            idx_name=sql.Identifier(f"idx_{connector}_scraped_city"),
            schema=sql.Identifier(RAW_SCHEMA),
            table=sql.Identifier(connector),
        )

        with conn.cursor() as cur:
            cur.execute(create_schema)
            cur.execute(create_table)
            cur.execute(create_index)

    def load(self, connector: str, records: Iterable[RawRecord]) -> int:
        """Stream records into `raw.<connector>` and return the number of rows attempted."""
        insert_query = sql.SQL(
            """
            INSERT INTO {schema}.{table} (
                run_id,
                connector,
                target_id,
                country,
                city,
                vertical,
                source_item_id,
                scraped_at_utc,
                raw_payload
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, target_id, source_item_id) DO NOTHING;
            """
        ).format(
            schema=sql.Identifier(RAW_SCHEMA),
            table=sql.Identifier(connector),
        )

        total_rows = 0
        with psycopg.connect(self._dsn) as conn:
            self.ensure_table(conn, connector)

            with conn.cursor() as cur:
                for batch in _chunked(records, self._batch_size):
                    rows = [
                        (
                            r.run_id,
                            r.connector,
                            r.target_id,
                            r.country,
                            r.city,
                            r.vertical,
                            r.source_item_id,
                            r.scraped_at_utc,
                            Jsonb(r.raw_payload),
                        )
                        for r in batch
                    ]
                    cur.executemany(insert_query, rows)
                    total_rows += len(rows)

            conn.commit()

        logger.info("Loaded %d raw records into %s.%s", total_rows, RAW_SCHEMA, connector)
        return total_rows