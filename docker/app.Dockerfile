FROM ghcr.io/astral-sh/uv:0.13.13 AS uv

FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home app
COPY --from=uv /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH=/app/.venv/bin:$PATH
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY db ./db
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev

ARG LAUNCHPAD_BUILD_ID=dev
ENV LAUNCHPAD_BUILD_ID=$LAUNCHPAD_BUILD_ID
USER app
