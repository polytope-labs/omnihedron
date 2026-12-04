#!/bin/sh
# Load every test fixture into one database.
#
# The connection comes from the usual libpq variables: PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE.
# Used by both compose files and by scripts/setup_db.sh, so CI and a local run load the same data.
set -e
cd "$(dirname "$0")"

# Schema `app`: a pg_dump of a real multi-chain SubQuery database, plus one table per PostgreSQL type.
psql -q -f test_db.sql
psql -q -v ON_ERROR_STOP=1 -f type_coverage.sql

# Schema `edge`: SubQuery's single-chain layout with edge-case rows (edge.sql), then the tables each
# parity test file adds to it (edge_<area>.sql).
for f in edge.sql edge_*.sql; do
	psql -q -v ON_ERROR_STOP=1 -f "$f"
done

# Schema `omniplex`: the layout production runs on. Omniplex's tables and metadata tables, with a
# sample of real rows that the client applications' queries are run against.
psql -q -v ON_ERROR_STOP=1 -f omniplex.sql

# A role that can only SELECT. `information_schema` hides constraints from such a role, so the
# service must read them from `pg_catalog`; tests/parity_naming.rs checks that it does.
psql -q -v ON_ERROR_STOP=1 <<'SQL'
DO $$ BEGIN
	CREATE ROLE parity_ro LOGIN PASSWORD 'parity_ro';
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
GRANT USAGE ON SCHEMA app TO parity_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO parity_ro;
SQL
