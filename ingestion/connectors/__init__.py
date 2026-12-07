"""Connector registry mapping `targets.yaml` connector names to classes."""

from __future__ import annotations

from ingestion.connectors.base import BaseConnector
from ingestion.connectors.dotproperty import DotPropertyConnector
from ingestion.connectors.fazwaz import FazWazConnector
from ingestion.connectors.fx_api import FxApiConnector
from ingestion.core.http import HttpClient

CONNECTOR_REGISTRY: dict[str, type[BaseConnector]] = {
    DotPropertyConnector.name: DotPropertyConnector,
    FazWazConnector.name: FazWazConnector,
    FxApiConnector.name: FxApiConnector,
}


def get_connector(name: str, http_client: HttpClient) -> BaseConnector:
    """Instantiate a registered connector by name."""
    connector_cls = CONNECTOR_REGISTRY.get(name)
    if connector_cls is None:
        available = ", ".join(sorted(CONNECTOR_REGISTRY))
        raise ValueError(
            f"Unknown connector {name!r}. Registered connectors: [{available}]"
        )
    return connector_cls(http_client=http_client)