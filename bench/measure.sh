#!/bin/sh
set -eu
export LC_ALL=C

# Even ids route to shard0 with the two-shard benchmark configuration.
psql -X -v ON_ERROR_STOP=1 -h shard0 -c \
    "INSERT INTO users (id, name) SELECT id, 'bench' FROM generate_series(2, 20000, 2) AS id" \
    -c 'ANALYZE users'

check_route() {
    row=$(psql -XAt -v ON_ERROR_STOP=1 -h "$1" -p "$2" -c 'SELECT id FROM users WHERE id = 4')
    if [ "$row" != 4 ]; then
        echo "Expected row 4 through $1, got '$row'" >&2
        exit 1
    fi
}

run_pgbench() {
    pgbench -h "$1" -p "$2" -n -M simple -c 1 -j 1 -t "$3" \
        --random-seed=42 -f /bench/lookup.sql "$PGDATABASE"
}

check_route shard0 5432
check_route proxy 6161
pgbench --version
run_pgbench shard0 5432 100 >/dev/null
run_pgbench proxy 6161 100 >/dev/null

for round in 1 2 3; do
    printf '\nRound %s: direct to shard0\n' "$round"
    run_pgbench shard0 5432 1000
    printf '\nRound %s: through pgshard to shard0\n' "$round"
    run_pgbench proxy 6161 1000
done
