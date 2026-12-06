FROM python:3.15.1-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /bin/uv
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV UV_PYTHON_DOWNLOADS=never
ENV UV_PROJECT_ENVIRONMENT=/src/.venv
ENV PATH="/src/.venv/bin:$PATH"

WORKDIR /src

COPY catcher/pyproject.toml catcher/uv.lock ./catcher/
RUN uv sync --project catcher --frozen --no-dev --no-cache

COPY catcher/ ./catcher/

# Python runs as PID 1 and ignores SIGTERM, so stop with SIGINT instead:
# it raises KeyboardInterrupt and main sets the stop event and joins all
# catcher threads.
STOPSIGNAL SIGINT

ENTRYPOINT [ "python", "-m", "catcher" ]
