#!/usr/bin/env bash
# A REAL Postgres failover under load: a primary and a streaming-replica standby run in Docker; test/failover submits
# jobs through the real Notifier, Listeners and Workers (behind a retargetable TCP proxy standing in for the virtual
# IP / DNS name / proxy that moves in production) while this script SIGKILLs the primary, promotes the standby, and
# repoints the proxy. It then checks that nothing is stuck, that listeners recovered, and that wake-up notifications
# work again on the new primary. Needs only docker and Go.
#
#   ./scripts/failover-verify.sh          # about 1.5 minutes
#   FAILOVER_ARGS=-no-notify ./scripts/failover-verify.sh   # a deliberate break: the notification check must FAIL
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; export PATH="$HOME/sdk/go/bin:$PATH"
NET=fnet; A=fo-a; B=fo-b; SW=/tmp/failover.switch; LOG=$(mktemp)
cleanup() { docker rm -f "$A" "$B" >/dev/null 2>&1 || true; docker network rm "$NET" >/dev/null 2>&1 || true; rm -f "$SW"; }
trap cleanup EXIT; cleanup
docker network create "$NET" >/dev/null

echo "== primary and streaming standby"
docker run -d --name "$A" --network "$NET" -p 127.0.0.1:55441:5432 -e POSTGRES_PASSWORD=postgres postgres:16 \
  -c wal_level=replica -c max_wal_senders=5 -c hot_standby=on -c max_connections=200 >/dev/null
for _ in $(seq 40); do docker exec "$A" pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
docker exec "$A" bash -c 'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
docker exec "$A" psql -U postgres -Atc "select pg_reload_conf()" >/dev/null
docker run -d --name "$B" --network "$NET" -p 127.0.0.1:55442:5432 --user postgres --entrypoint bash postgres:16 -c \
  'PGPASSWORD=postgres pg_basebackup -h fo-a -U postgres -D "$PGDATA" -R -X stream && chmod 700 "$PGDATA" && exec postgres -c hot_standby=on -c max_connections=200' >/dev/null
for _ in $(seq 60); do [ "$(docker exec "$B" psql -U postgres -Atc "select pg_is_in_recovery()" 2>/dev/null || true)" = t ] && break; sleep 1; done
[ "$(docker exec "$B" psql -U postgres -Atc "select pg_is_in_recovery()")" = t ] || { echo "standby did not come up in recovery" >&2; docker logs "$B" | tail -5; exit 1; }
echo "   standby is streaming: $(docker exec "$A" psql -U postgres -Atc "select state from pg_stat_replication")"

echo "== run the application against the proxy, and fail over while it submits"
(cd "$ROOT" && go build -o /tmp/failover.bin ./test/failover)
/tmp/failover.bin -switchfile "$SW" ${FAILOVER_ARGS:-} >"$LOG" 2>&1 &
APP=$!
for _ in $(seq 120); do grep -q "submitting for" "$LOG" && break; kill -0 $APP 2>/dev/null || { cat "$LOG"; exit 1; }; sleep 0.5; done
sleep 8
echo "   SIGKILL the primary"; date +%T.%N | cut -c1-12 >/dev/null
docker kill "$A" >/dev/null
sleep 2
echo "   promote the standby"
docker exec -u postgres "$B" pg_ctl promote -D /var/lib/postgresql/data >/dev/null
for _ in $(seq 60); do [ "$(docker exec "$B" psql -U postgres -Atc "select pg_is_in_recovery()" 2>/dev/null || echo t)" = f ] && break; sleep 0.5; done
echo "   repoint the proxy at the new primary"
echo "127.0.0.1:55442" > "$SW"
set +e; wait $APP; RC=$?; set -e
cat "$LOG"
exit $RC
