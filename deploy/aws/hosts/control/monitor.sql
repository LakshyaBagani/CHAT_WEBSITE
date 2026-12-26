-- A login for the monitoring: it may read statistics and change nothing.
\getenv password MONITOR_DB_PASSWORD
SELECT 'CREATE ROLE load_monitor LOGIN'
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'load_monitor') \gexec
ALTER ROLE load_monitor PASSWORD :'password';
ALTER ROLE load_monitor SET default_transaction_read_only = on;
GRANT pg_monitor TO load_monitor;
GRANT CONNECT ON DATABASE postgres TO load_monitor;
