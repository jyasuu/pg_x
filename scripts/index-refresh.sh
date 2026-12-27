#!/bin/sh
# Periodic SQL -> Elasticsearch index refresh (docker-compose
# `index-refresh` service; see README "Periodic index refresh").
#
# Each cycle re-runs `pgx export -m elasticsearch` with --id-field as
# the document _id, so rows upsert instead of duplicating. Rows that
# disappear from the query result are NOT deleted from the index.
# A failed cycle is logged and retried after the interval; the loop
# itself only exits on SIGTERM/SIGINT (or REFRESH_ONCE=1, which runs
# a single cycle and exits with its status — for smoke tests).
#
# Env: DATABASE_URL, ES_URL, REFRESH_QUERY, REFRESH_INDEX,
#      REFRESH_ID_FIELD, REFRESH_INTERVAL (seconds, default 30),
#      PGX_BINARY (default: pgx on PATH).

set -u

PGX="${PGX_BINARY:-pgx}"
QUERY="${REFRESH_QUERY:-SELECT mat_no, name, status FROM materials}"
INDEX="${REFRESH_INDEX:-materials}"
ID_FIELD="${REFRESH_ID_FIELD:-mat_no}"
INTERVAL="${REFRESH_INTERVAL:-30}"
ES_URL="${ES_URL:-http://elasticsearch:9200}"

for var in DATABASE_URL QUERY INDEX ID_FIELD ES_URL; do
    eval "value=\${$var:-}"
    if [ -z "$value" ]; then
        echo "index-refresh: $var must not be empty" >&2
        exit 1
    fi
done

case "$INTERVAL" in
    '' | *[!0-9]*)
        echo "index-refresh: REFRESH_INTERVAL must be a positive integer (got '$INTERVAL')" >&2
        exit 1
        ;;
esac
if [ "$INTERVAL" -eq 0 ]; then
    echo "index-refresh: REFRESH_INTERVAL must be a positive integer (got '0')" >&2
    exit 1
fi

# Sleep in the background and wait on it so SIGTERM/SIGINT stop the
# loop promptly instead of after the remaining interval.
sleep_pid=""
trap 'kill "$sleep_pid" 2>/dev/null; exit 0' TERM INT

while :; do
    echo "index-refresh: exporting to index '$INDEX' (id field '$ID_FIELD')"
    if "$PGX" -U "$DATABASE_URL" export -q "$QUERY" -m elasticsearch \
        --es-url "$ES_URL" --index "$INDEX" --id-field "$ID_FIELD" \
        --progress=false; then
        status=0
    else
        status=$?
        echo "index-refresh: export failed (exit $status); retrying in ${INTERVAL}s" >&2
    fi
    if [ "${REFRESH_ONCE:-}" = "1" ]; then
        exit "$status"
    fi
    sleep "$INTERVAL" &
    sleep_pid=$!
    wait "$sleep_pid" 2>/dev/null
    sleep_pid=""
done
