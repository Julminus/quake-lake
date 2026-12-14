# Three images from one file:
#   docker build .                    the CLI image (the last stage): bronze, silver and gold
#   docker build --target airflow .   Airflow with the same pipeline, for compose.yaml
#   docker build --target dashboard . the Streamlit dashboard on gold's Parquet, for compose.yaml
#
# The CLI: build the wheel and its dependencies with uv, then copy only the
# virtualenv into a slim runtime image (no compiler, no uv, no source tree).
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

# Airflow (the slim image: core and the five providers it requires, standard among them)
# and the pipeline in a virtualenv of its own, /app/.venv, built against this image's
# Python, so Airflow's pinned dependencies and dbt's never have to agree. Tasks call
# /app/.venv/bin/... .
FROM apache/airflow:slim-3.4.1-python3.12@sha256:905da62be50f8121ff4ee61efd567bf196ac575dd86f5fce487fdb53ef06f4f8 AS airflow
# The metadata database is Postgres; the slim image has no drivers for it. compose.yaml's
# URL names psycopg2, and with psycopg (3) not installed Airflow 3.4 takes asyncpg for its
# async engine. These are the versions Airflow 3.4.1's constraints pin.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "psycopg2-binary==2.9.13" "asyncpg==0.32.0"
USER root
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
# uv is mounted for the build, not copied into the image, and so is its download cache
# (the base image puts UV_CACHE_DIR in /tmp/.cache/uv: 689 MB that would ship otherwise).
RUN --mount=from=ghcr.io/astral-sh/uv:0.13.8,source=/uv,target=/bin/uv \
    --mount=type=cache,target=/tmp/.cache/uv \
    uv sync --locked --no-dev --no-install-project --python /usr/python/bin/python3.12
COPY src ./src
RUN --mount=from=ghcr.io/astral-sh/uv:0.13.8,source=/uv,target=/bin/uv \
    --mount=type=cache,target=/tmp/.cache/uv \
    uv sync --locked --no-dev --no-editable --python /usr/python/bin/python3.12
# dbt runs from /app, so the relative paths in transform/ (src/quake_lake/provinces.csv,
# lake/gold.duckdb) resolve as they do in a checkout; it writes target/ and logs/ in
# transform/.
COPY --chown=airflow:root transform ./transform
RUN install -d -o airflow -g root /app/lake
USER airflow
# DuckDB reads silver on S3 through its httpfs extension; install it now, not at run time.
RUN /app/.venv/bin/python -c "import duckdb; duckdb.sql('INSTALL httpfs')"
ENV DBT_PROJECT_DIR=/app/transform DBT_PROFILES_DIR=/app/transform
WORKDIR /opt/airflow

# The dashboard: the CLI's build plus the dashboard extra, reading the marts the DAG's
# export_gold task writes ($GOLD_PARQUET), never gold.duckdb, which the gold task writes.
FROM build AS dashboard-build
RUN uv sync --locked --no-dev --no-editable --extra dashboard

FROM python:3.12-slim AS dashboard
RUN useradd --create-home --uid 1000 quake
COPY --from=dashboard-build /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 GOLD_PARQUET=/app/lake/gold_parquet \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
RUN ln -s "$(python -c 'import quake_lake.dashboard as d; print(d.__file__)')" /app/dashboard.py
USER quake
EXPOSE 8501
CMD ["streamlit", "run", "/app/dashboard.py", "--server.address=0.0.0.0", "--server.headless=true", \
     "--server.fileWatcherType=none"]

FROM python:3.12-slim
# /work is where the default bronze (lake/bronze) lands, so the user must own it.
RUN useradd --create-home --uid 1000 quake && install -d -o quake -g quake /work
COPY --from=build /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
WORKDIR /work
USER quake
ENTRYPOINT ["quake-lake"]
CMD ["--help"]
