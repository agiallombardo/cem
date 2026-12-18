# One image for the API, the worker, the scheduler and the migrations (docker-compose.yml).
# Azure App Service does not use it: it runs the source on its built-in Python runtime.
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
# The source layout is kept: `cem db upgrade` finds alembic.ini two levels above the package.
COPY . .
RUN uv sync --frozen --no-dev

FROM python:3.12-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin cem
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=build /app /app
USER cem
EXPOSE 8000
CMD ["/app/scripts/run/api.sh"]
