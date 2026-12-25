#!/usr/bin/env bash
# One database and one login for each service. A login can open only its own
# database. Safe to run again; it also applies changed passwords.
set -euo pipefail

for service in user group media notification; do
  database="${service}_db"
  login="${service}_service"
  variable="${service^^}_DB_PASSWORD"
  export NEW_PASSWORD="${!variable}"
  psql --quiet --no-psqlrc -v ON_ERROR_STOP=1 -v db="$database" -v login="$login" <<'SQL'
\getenv password NEW_PASSWORD
SELECT format('CREATE ROLE %I LOGIN', :'login')
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'login') \gexec
ALTER ROLE :"login" PASSWORD :'password';
SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'login')
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
SQL
  echo "$database is ready"
done
psql --quiet --no-psqlrc -v ON_ERROR_STOP=1 -c 'REVOKE ALL ON DATABASE postgres FROM PUBLIC'
