#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
pg=$(docker run --rm -d -e POSTGRES_PASSWORD -p 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data:size=256m postgres:17-alpine)
trap 'docker stop -t 5 "$pg" >/dev/null' EXIT
port=$(docker port "$pg" 5432/tcp | cut -d: -f2)
export KB_DISPOSABLE_POSTGRES="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$port/postgres?sslmode=disable"
for attempt in $(seq 1 45); do
    if docker exec "$pg" pg_isready -q -h 127.0.0.1 -U postgres; then
        go test -race -count=1 -run '^TestPostgres$' .
        docker exec -i "$pg" sh -e <<'SQL'
pg_dump -U postgres -Fc -f /tmp/backup.dump postgres
createdb -U postgres restored
pg_restore -U postgres --exit-on-error -d restored /tmp/backup.dump
test "$(psql -U postgres -d restored -Atc "SELECT count(*) FROM boxes WHERE tenant='concurrent' AND state='Terminated'")" = 1
test "$(psql -U postgres -d restored -Atc "SELECT count(*) FROM workspaces WHERE owner='' AND idle_since>0")" = 1
echo "Verified PostgreSQL restore into a separate database"
SQL
        exit 0
    fi
    sleep 1
done
echo "Temporary PostgreSQL server did not become ready" >&2
exit 1
