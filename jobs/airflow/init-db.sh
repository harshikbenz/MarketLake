#!/bin/bash
# Sourced only when the Compose database is initialized.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v dbpass="$ML_DB_PASSWORD" -v metapass="$ML_META_PASSWORD" <<'SQL'
CREATE ROLE publisher LOGIN PASSWORD :'dbpass';
CREATE ROLE orchestrator LOGIN PASSWORD :'metapass';
CREATE DATABASE market OWNER publisher;
CREATE DATABASE airflow OWNER orchestrator;
REVOKE CONNECT ON DATABASE market FROM PUBLIC;
REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
GRANT CONNECT ON DATABASE airflow TO orchestrator;
GRANT CONNECT ON DATABASE market TO publisher;
SQL
