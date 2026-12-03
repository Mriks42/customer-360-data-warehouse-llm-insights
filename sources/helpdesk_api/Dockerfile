# Mock helpdesk API image. Build context is the repo root (see docker-compose.yml);
# .dockerignore keeps data/ out of the context.
FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH"

# Dependencies first (cached layer), installed exactly as pinned in uv.lock. Only the API's
# own group (fastapi, uvicorn): the image doesn't need Spark, dbt or the Snowflake connector.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-install-project --only-group helpdesk-api

COPY sources/__init__.py sources/__init__.py
COPY sources/helpdesk_api sources/helpdesk_api

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000
CMD ["uvicorn", "sources.helpdesk_api.app:create_app_from_env", "--factory", "--host", "0.0.0.0", "--port", "8000"]
