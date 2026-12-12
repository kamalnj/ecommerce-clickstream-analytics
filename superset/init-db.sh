#!/bin/sh

set -eu

: "${SUPERSET_DB_PASSWORD:?Missing Superset DB password}"
: "${ANALYTICS_DB_PASSWORD:?Missing Analytics DB password}"

psql -v ON_ERROR_STOP=1     --username "$POSTGRES_USER"     --dbname "$POSTGRES_DB"     --set=superset_password="$SUPERSET_DB_PASSWORD"     --set=analytics_password="$ANALYTICS_DB_PASSWORD" <<'SQL'

CREATE USER superset_user WITH PASSWORD :'superset_password';
CREATE DATABASE superset_meta OWNER superset_user;

CREATE USER analytics_user WITH PASSWORD :'analytics_password';
CREATE DATABASE analytics OWNER analytics_user;

SQL
