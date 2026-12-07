#!/bin/sh
set -eu
psql -X -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --set=reader_password="$CG_READER_PASSWORD" <<'SQL'
CREATE ROLE cg_reader LOGIN PASSWORD :'reader_password';
GRANT USAGE ON SCHEMA cascadeguard TO cg_reader;
GRANT SELECT ON cascadeguard.runs, cascadeguard.effects, cascadeguard.reports TO cg_reader;
SQL
