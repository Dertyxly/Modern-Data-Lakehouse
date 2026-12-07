FROM apache/superset:latest

USER root
ENV UV_CACHE_DIR=/tmp/uv-cache
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary trino
USER superset