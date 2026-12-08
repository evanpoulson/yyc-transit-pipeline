FROM python:3.15.1-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /bin/uv
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV UV_PYTHON_DOWNLOADS=never
ENV PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Install third-party dependencies first so code edits don't bust the cache.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache --no-install-project

# Copy source and install the loader package into the virtualenv.
COPY src/ ./src/
RUN uv sync --frozen --no-dev --no-cache --no-editable

ENTRYPOINT [ "python", "-m", "loader" ]
