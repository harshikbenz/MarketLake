#!/usr/bin/env bash
# Fresh study with isolated, socket-only PostgreSQL. No user database is touched.
set -euo pipefail
base="${1:-work/spot-check}"
mkdir -p "$(dirname "$base")"
mkdir "$base"
export PYTHONPATH=src:scripts
bin="${PG_BINDIR:-$(pg_config --bindir)}"
tmp="$(mktemp -d /tmp/spot.XXXXXXXX)"
trap 'if test -f "$tmp/data/postmaster.pid"; then "$bin/pg_ctl" -D "$tmp/data" -m fast -w stop; fi; rm -rf "$tmp"' EXIT
"$bin/initdb" -D "$tmp/data" --no-locale -E UTF8 -U marketlake --auth-local=trust --auth-host=reject
"$bin/pg_ctl" -D "$tmp/data" -w -o "-c listen_addresses='' -c unix_socket_directories=$tmp" -l "$PWD/$base/postgres.log" start
export PGHOST="$tmp" PGUSER=marketlake PGDATABASE=postgres
unset PGSERVICE PGHOSTADDR PGPORT PGOPTIONS
python scripts/spot.py --root "$base" --study --fetch --postgres
python scripts/spot.py --root "$base" --study --postgres
python tests/spot_engine.py --disposable-study "$base"
python tests/spot_increment.py "$base"
