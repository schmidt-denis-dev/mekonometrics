"""Abstract base interface for all Mekonometrics ingestion connectors."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator
from typing import ClassVar

from ingestion.core.contracts import RawRecord, TargetConfig
from ingestion.core.http import HttpClient


class BaseConnector(ABC):
    """Contract that every platform connector (API, web scraper, Telegram) must implement."""

    name: ClassVar[str]

    def __init__(self, http_client: HttpClient) -> None:
        self.http = http_client

    @abstractmethod
    def fetch(self, target: TargetConfig, run_id: str) -> Iterator[RawRecord]:
        """Extract raw items for a single target and yield validated RawRecords."""
        raise NotImplementedError