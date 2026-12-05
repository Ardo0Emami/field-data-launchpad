#!/bin/bash
# Roles and databases. Passwords arrive as psql variables, so quoting is handled by psql.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v mig="$LP_PG_MIGRATOR_PASSWORD" -v pipe="$LP_PG_PIPELINE_PASSWORD" -v api="$LP_PG_API_PASSWORD" \
  -v ops="$LP_PG_READONLY_OPS_PASSWORD" -v af="$LP_PG_AIRFLOW_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN', r)
FROM unnest(ARRAY['lp_migrator', 'lp_pipeline', 'lp_api', 'lp_readonly_ops', 'airflow']) AS r
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) \gexec

ALTER ROLE lp_migrator PASSWORD :'mig';
ALTER ROLE lp_pipeline PASSWORD :'pipe';
ALTER ROLE lp_api NOBYPASSRLS NOINHERIT PASSWORD :'api';
ALTER ROLE lp_readonly_ops PASSWORD :'ops';
ALTER ROLE airflow PASSWORD :'af';

SELECT 'CREATE DATABASE launchpad OWNER lp_migrator'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'launchpad') \gexec
SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow') \gexec

REVOKE CONNECT ON DATABASE launchpad FROM PUBLIC;
REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
GRANT CONNECT ON DATABASE launchpad TO lp_migrator, lp_pipeline, lp_api, lp_readonly_ops;
GRANT CONNECT ON DATABASE airflow TO airflow;
SQL
