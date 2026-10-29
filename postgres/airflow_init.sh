#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v airflow_password="$AIRFLOW_DB_PASSWORD" <<'SQL'
SELECT format(
    'CREATE ROLE airflow LOGIN PASSWORD %L',
    :'airflow_password'
) \gexec

CREATE DATABASE airflow_db OWNER airflow;
SQL