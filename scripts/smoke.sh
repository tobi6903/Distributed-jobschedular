#!/usr/bin/env bash
# End-to-end smoke test of the running Compose stack (make up first). It checks the things that
# only a real stack can prove: containers talk to each other, Prometheus scrapes every replica,
# exactly one scheduler leads, a retrying job completes, cron fires, and one trace spans the API
# and worker containers in Tempo.
source "$(dirname "$0")/lib-compose.sh"
FAILED=0
wait_ready
TENANT="smoke-$(date +%s)"
KEY=$(mint_key "$TENANT"); export KEY

# 1. A job that fails twice then succeeds: exercises API -> Postgres -> worker -> retry/backoff.
ID=$(api POST /jobs '{"type":"flaky","payload":{"succeed_on_attempt":3}}' | jget "d['id']")
for _ in $(seq 60); do ST=$(api GET /jobs/$ID | jget "d['status']"); [ "$ST" = succeeded ] && break; sleep 1; done
ATT=$(api GET /jobs/$ID | jget "d['attempts']")
[ "$ST" = succeeded ] && [ "$ATT" = 3 ] && pass "retrying job succeeded on attempt 3" || fail "flaky job: status=$ST attempts=$ATT"

# 1b. A workflow (diamond): extract -> (clean, enrich) -> load, through the API, the database trigger and the workers.
#     The join must not run before both branches, so it must finish last; and every step must have run once.
WF=$(api POST /workflows '{"steps":[
  {"name":"extract","type":"noop"},
  {"name":"clean","type":"noop","depends_on":["extract"]},
  {"name":"enrich","type":"noop","depends_on":["extract"]},
  {"name":"load","type":"noop","depends_on":["clean","enrich"]}]}' | jget "d['id']")
for _ in $(seq 60); do WST=$(api GET /workflows/$WF | jget "d['status']"); [ "$WST" = succeeded ] && break; sleep 1; done
ORDER=$(psql_ -c "select string_agg(step, ',' order by finished_at, step) from jobs where workflow_id='$WF'")
[ "$WST" = succeeded ] && [ "${ORDER##*,}" = load ] && [ "${ORDER%%,*}" = extract ] && pass "workflow ran in dependency order ($ORDER)" || fail "workflow: status=$WST order=$ORDER"

# 2. Cron: a every-2s schedule must create jobs, with unique per-slot keys.
# Each run uses its own tenant (a fresh key above) and deletes the schedule afterwards: schedule names are
# unique per tenant, so a leftover would make the next run fail with 409, and it would fire every 2s forever.
SCHED=$(api POST /schedules '{"name":"smoke-cron","cron_expr":"@every 2s","misfire_policy":"fire_all","type":"noop"}' | jget "d['id']")
trap 'api DELETE /schedules/$SCHED >/dev/null 2>&1 || true' EXIT
sleep 12
N=$(psql_ -c "select count(*)||' '||count(distinct idempotency_key) from jobs where tenant_id='$TENANT' and idempotency_key like 'cron:%'")
set -- $N
[ "$1" -ge 3 ] && [ "$1" = "$2" ] && pass "cron fired $1 slots, all distinct" || fail "cron slots: total=$1 distinct=$2"

# 3. Prometheus scraped every replica (api + 2 workers + 2 schedulers) and exactly one scheduler leads.
sleep 15
UP=$(curl -fsS --data-urlencode 'query=count(up{job=~"api|worker|scheduler"}==1)' "$PROM/api/v1/query" | jget "d['data']['result'][0]['value'][1]")
[ "$UP" -ge 5 ] && pass "Prometheus scrapes $UP/5 replicas" || fail "only $UP/5 targets up"
LEAD=$(curl -fsS --data-urlencode 'query=sum(jobscheduler_scheduler_is_leader)' "$PROM/api/v1/query" | jget "d['data']['result'][0]['value'][1]")
[ "$LEAD" = 1 ] && pass "exactly one scheduler leads" || fail "scheduler leaders = $LEAD"

# 4. One distributed trace spanning the api and worker containers.
ID=$(api POST /jobs '{"type":"noop"}' | jget "d['id']"); sleep 10
TRACE=$("${COMPOSE[@]}" logs worker --no-log-prefix 2>&1 | grep "\"job_id\":\"$ID\"" | grep -o '"trace_id":"[0-9a-f]*"' | head -1 | cut -d'"' -f4)
SVCS=$("${COMPOSE[@]}" exec -T grafana wget -qO- "http://tempo:3200/api/traces/$TRACE" 2>/dev/null | python3 -c "
import sys,json
d=json.load(sys.stdin); print(','.join(sorted({a['value']['stringValue'] for b in d['batches'] for a in b['resource']['attributes'] if a['key']=='service.name'})))" 2>/dev/null || true)
[ "$SVCS" = "jobscheduler-api,jobscheduler-worker" ] && pass "one trace spans the api and worker containers" || fail "trace services: '${SVCS}'"

# 5. Webhooks through the outbox: register the bundled sink as a receiver, finish three jobs that opted in (two succeed,
#    one fails for good), and the relay (inside the scheduler containers) must deliver exactly those three events, signed.
WH=$(api POST /webhooks '{"url":"http://sink:9090/"}')
WHID=$(echo "$WH" | jget "d['id']"); WHSECRET=$(echo "$WH" | jget "d['secret']")
start_sink "$WHSECRET"
api POST /jobs '{"type":"noop","emit_events":true}' >/dev/null
api POST /jobs '{"type":"noop","emit_events":true}' >/dev/null
api POST /jobs '{"type":"fail","payload":{"permanent":true},"emit_events":true}' >/dev/null
for _ in $(seq 40); do D=$(curl -fsS "$SINK/stats" | jget "d['distinct']"); [ "$D" = 3 ] && break; sleep 1; done
STATS=$(curl -fsS "$SINK/stats")
BAD=$(echo "$STATS" | jget "d['bad_signatures']+d['malformed']")
[ "$D" = 3 ] && [ "$BAD" = 0 ] && pass "webhook relay delivered 3 signed events to the sink ($STATS)" || fail "webhook delivery: $STATS"
TYPES=$(psql_ -c "select string_agg(event_type||'='||n, ',' order by event_type) from (select event_type, count(*) n from outbox where endpoint_id='$WHID' group by 1) t")
[ "$TYPES" = "job.failed=1,job.succeeded=2" ] && pass "outbox rows: $TYPES" || fail "outbox rows: $TYPES"
api DELETE /webhooks/$WHID >/dev/null || true

[ "$FAILED" = 0 ] && echo "SMOKE PASSED" || { echo "SMOKE FAILED"; exit 1; }
