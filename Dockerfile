# The ingester image: Python 3.12, dependencies exactly as in uv.lock, runs as a non-root user.
# Used locally and on EC2 (where there is no uv: every Python command runs in this image).
FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

COPY --from=ghcr.io/astral-sh/uv:0.9.18@sha256:5713fa8217f92b80223bc83aac7db36ec80a84437dbc0d04bbc659cae030d8c9 /uv /bin/uv

ENV UV_FROZEN=1 \
    UV_NO_CACHE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
# dependencies first, so a code change does not reinstall them
COPY pyproject.toml uv.lock ./
RUN uv sync --no-dev --no-install-project
COPY usdc_stream ./usdc_stream
COPY ops ./ops
COPY sql ./sql
COPY clickhouse/schema.sql.in ./clickhouse/schema.sql.in
RUN uv sync --no-dev && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app

USER 10001
ENTRYPOINT ["/opt/venv/bin/python", "-m", "usdc_stream.cli"]
