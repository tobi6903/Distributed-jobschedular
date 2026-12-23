#!/bin/bash
# Measures the outbox (webhook events): what the trigger costs every job, and how fast the relay delivers.
#   1. trigger cost: 20,000 UPDATEs to a terminal status inside one server-side loop (no client, no commit, so the
#      trigger's own cost is not buried in network and fsync noise), with the outbox trigger enabled and disabled,
#      alternating, ROUNDS times each. Writes docs/perf/data/outbox-trigger.csv (config,round,us_per_update).
#   2. relay throughput: BenchmarkRelayThroughput, RUNS times. Writes docs/perf/data/outbox-relay.csv
#      (bench,run,metric,value).
#
#   ./scripts/perf-outbox.sh      # about 4 minutes; starts its own Postgres 16 in Docker (fsync on)
# Variables: ROUNDS (6), RUNS (3), ONLY=relay or ONLY=trigger to run one part (the other file is left as it is).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; export PATH="$HOME/sdk/go/bin:$PATH"
ROUNDS=${ROUNDS:-6}; RUNS=${RUNS:-3}; DATA="$ROOT/docs/perf/data"; mkdir -p "$DATA"
docker rm -f perf-outbox-pg >/dev/null 2>&1 || true
docker run -d --name perf-outbox-pg -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:55439:5432 postgres:16 -c max_connections=300 >/dev/null
trap 'docker rm -f perf-outbox-pg >/dev/null 2>&1 || true' EXIT
for _ in $(seq 40); do docker exec perf-outbox-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
sleep 2
BASE='postgres://postgres:postgres@localhost:55439'
psql_in() { docker exec -i perf-outbox-pg psql -U postgres -d "$1" -q "${@:2}"; }

ONLY=${ONLY:-all}
if [ "$ONLY" != relay ]; then
docker exec perf-outbox-pg psql -U postgres -q -c "CREATE DATABASE trig" >/dev/null
(cd "$ROOT" && DATABASE_URL="$BASE/trig?sslmode=disable" go run ./cmd/jobctl migrate up >/dev/null)
LOOP=$(mktemp); trap 'rm -f "$LOOP"; docker rm -f perf-outbox-pg >/dev/null 2>&1 || true' EXIT
cat > "$LOOP" <<'SQL'
\set ON_ERROR_STOP on
TRUNCATE jobs CASCADE;
INSERT INTO jobs (tenant_id, type, status, locked_by, locked_until, attempts)
  SELECT 'bench', 't', 'running', 'w', now() + interval '1 hour', 1 FROM generate_series(1, 20000);
DO $$
DECLARE r record; t0 timestamptz; ms float8;
BEGIN
  t0 := clock_timestamp();
  FOR r IN SELECT id FROM jobs LOOP
    UPDATE jobs SET status='succeeded', locked_by=NULL, locked_until=NULL, finished_at=now(), updated_at=now() WHERE id=r.id AND status='running';
  END LOOP;
  ms := extract(epoch from clock_timestamp()-t0)*1000;
  RAISE NOTICE 'RESULT %', round((ms*1000/20000)::numeric, 2);
END $$;
SQL
echo "config,round,us_per_update" > "$DATA/outbox-trigger.csv"
for r in $(seq "$ROUNDS"); do
  for cfg in ENABLE DISABLE; do   # alternate, so drift hits both equally
    docker exec perf-outbox-pg psql -U postgres -d trig -q -c "ALTER TABLE jobs $cfg TRIGGER jobs_emit_event"
    v=$(psql_in trig < "$LOOP" 2>&1 | sed -n 's/.*RESULT //p')
    [ -n "$v" ] || { echo "no result from the loop" >&2; exit 1; }
    echo "$cfg,$r,$v" >> "$DATA/outbox-trigger.csv"
  done
  echo "trigger round $r/$ROUNDS done"
done
fi

if [ "$ONLY" != trigger ]; then
export TEST_DATABASE_URL="$BASE/postgres?sslmode=disable" REQUIRE_TEST_DB=1
echo "bench,run,metric,value" > "$DATA/outbox-relay.csv"
for run in $(seq "$RUNS"); do
  (cd "$ROOT" && go test -run '^$' -bench RelayThroughput -benchtime 1x ./test/integration/ 2>&1) |
    grep '^Benchmark' | awk -v r="$run" '{n=$1; sub(/-[0-9]+$/,"",n); for (i=3;i<NF;i+=2) if ($(i+1) != "ns/op") print n","r","$(i+1)","$i}' >> "$DATA/outbox-relay.csv"
  echo "relay run $run/$RUNS done"
done
fi
echo "wrote $DATA/outbox-trigger.csv and $DATA/outbox-relay.csv"
