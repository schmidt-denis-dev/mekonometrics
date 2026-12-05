FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app

# Install dependencies first for better Docker layer caching
COPY pyproject.toml uv.lock* ./
RUN uv sync --frozen --no-dev --no-install-project || uv sync --no-dev --no-install-project

# Copy application source
COPY src ./src
COPY ingestion ./ingestion

RUN uv sync --frozen --no-dev || uv sync --no-dev

ENTRYPOINT ["uv", "run", "--no-sync", "python", "-m", "ingestion.run"]
