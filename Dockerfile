FROM postgres:17 AS db
COPY --chmod=0644 cascadeguard/schema.sql /docker-entrypoint-initdb.d/10-schema.sql
COPY --chmod=0644 docker/20-reader.sh /docker-entrypoint-initdb.d/20-reader.sh

FROM python:3.12-slim AS app
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY pyproject.toml ./
COPY cascadeguard ./cascadeguard
COPY tests ./tests
RUN pip install --no-cache-dir '.[test]'
