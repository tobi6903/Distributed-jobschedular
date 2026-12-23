#!/usr/bin/env bash
# Container-level chaos against the Compose stack (make up first): SIGKILL random worker and
# scheduler containers while 4,000 jobs, 100 four-step workflows (a diamond each, 1 s steps so kills land mid-step) and an every-2-seconds
# cron schedule run. Passes only if every job succeeded, every workflow succeeded with no step left
# waiting or cancelled, and no cron slot was missed or duplicated.
#   JOBS=4000 WORKFLOWS=100 KILL_SECONDS=40 ./scripts/chaos-docker.sh
# The 4,000 jobs and the workflows also opt in to webhook events, delivered to the bundled sink by the relays in the
# scheduler containers (which are among the SIGKILL targets): afterwards the sink must hold exactly one event for each
# of those jobs (more than one delivery of an event is allowed, and counted), every signature valid, nothing dead-lettered.
# Set CSV=path to also record "t,succeeded,kills" every 2 seconds (for charts); the wall-clock window is
# written next to it as <path>.window ("start_epoch end_epoch").
source "$(dirname "$0")/lib-compose.sh"
JOBS=${JOBS:-4000}; WORKFLOWS=${WORKFLOWS:-100}; KILL_SECONDS=${KILL_SECONDS:-40}; DEADLINE=${DEADLINE:-300}
wait_ready
KEY=$(mint_key chaos); export KEY
psql_ -c "truncate jobs cascade; delete from schedules; delete from webhook_endpoints where tenant_id = 'chaos'"
# The sink holds every delivery for 400 ms and records it even if the relay is gone by then, so a SIGKILL of a scheduler
# container lands mid-delivery with high probability and the event is delivered again: the at-least-once window, on purpose.
WH=$(api POST /webhooks '{"url":"http://sink:9090/"}'); WHSECRET=$(echo "$WH" | jget "d['secret']")
export SINK_DELAY=${SINK_DELAY:-400ms}
start_sink "$WHSECRET"
api POST /schedules '{"name":"chaos-every-2s","cron_expr":"@every 2s","misfire_policy":"fire_all","type":"noop"}' >/dev/null
psql_ -c "insert into jobs (tenant_id,type,payload,max_attempts,emit_events) select 'chaos','sleep','{\"seconds\":0.1}',20,true from generate_series(1,$JOBS)"
# Workflows: a diamond of 1 s steps each, long enough to be in flight when a kill lands (0.1 s steps finished between
# kills and the first version of this check never interrupted a single step), with a large attempt budget so a step
# killed mid-run is retried.
DIAMOND='{"emit_events":true,"steps":[
  {"name":"extract","type":"sleep","payload":{"seconds":1},"max_attempts":20},
  {"name":"clean","type":"sleep","payload":{"seconds":1},"max_attempts":20,"depends_on":["extract"]},
  {"name":"enrich","type":"sleep","payload":{"seconds":1},"max_attempts":20,"depends_on":["extract"]},
  {"name":"load","type":"sleep","payload":{"seconds":1},"max_attempts":20,"depends_on":["clean","enrich"]}]}'
for _ in $(seq "$WORKFLOWS"); do api POST /workflows "$DIAMOND" >/dev/null; done
wf_done() { psql_ -c "select count(*) from (select workflow_id from jobs where workflow_id is not null group by 1 having bool_and(status='succeeded')) t"; }
echo "chaos: $JOBS jobs + $WORKFLOWS workflows + cron every 2s; SIGKILL one container every 2s for ${KILL_SECONDS}s, then recovery"

# `docker kill` counts as a manual stop, so Docker does not apply restart: unless-stopped to it (a
# real crash or OOM kill is restarted). Play the orchestrator: restart what we killed.
restart_later() { sleep 1; docker start "$1" >/dev/null 2>&1; }
START=$(date +%s); kills=0
[ -n "${CSV:-}" ] && echo "t,succeeded,kills" > "$CSV"
while true; do
  ok=$(psql_ -c "select count(*) from jobs where type='sleep' and workflow_id is null and status='succeeded'")
  wf=$(wf_done)
  el=$(( $(date +%s) - START ))
  [ -n "${CSV:-}" ] && echo "$el,$ok,$kills" >> "$CSV"   # before the break, so the final point is recorded
  [ "$ok" = "$JOBS" ] && [ "$wf" = "$WORKFLOWS" ] && break
  [ "$el" -gt "$DEADLINE" ] && { echo "TIMEOUT after ${DEADLINE}s"; break; }
  if [ "$el" -lt "$KILL_SECONDS" ]; then
    if [ $((kills % 4)) = 3 ]; then t="scheduler-$((RANDOM%2+1))"; else t="worker-$((RANDOM%2+1))"; fi
    if docker kill "jobscheduler-$t" >/dev/null 2>&1; then kills=$((kills+1)); restart_later "jobscheduler-$t" & fi
    printf '  t=%3ds succeeded=%-5s workflows=%-3s killed=%s (last: %s)\n' "$el" "$ok" "$wf" "$kills" "$t"
  else
    printf '  t=%3ds succeeded=%-5s workflows=%-3s (recovering; no more kills)\n' "$el" "$ok" "$wf"
  fi
  sleep 2
done
wait
sleep 8   # let the surviving scheduler catch up any cron backlog
[ -n "${CSV:-}" ] && echo "$START $(date +%s)" > "${CSV%.csv}.window"

echo "=== chaos report ==="
echo "containers SIGKILLed: $kills"
psql_ -F' ' -c "select 'jobs succeeded: '||count(*) filter (where status='succeeded')||'   dead/failed: '||count(*) filter (where status in ('dead','failed'))||'   not finished: '||count(*) filter (where status not in ('succeeded','dead','failed'))||'   recovered (attempts>1): '||count(*) filter (where attempts>1) from jobs where type='sleep' and workflow_id is null" | tee /tmp/chaos-jobs.$$
psql_ -F' ' -c "select 'workflows succeeded: '||count(*) filter (where ok)||' of '||count(*)||'   steps stuck (waiting/cancelled/other): '||(select count(*) from jobs where workflow_id is not null and status<>'succeeded')||'   step runs recovered (attempts>1): '||(select count(*) from jobs where workflow_id is not null and attempts>1) from (select bool_and(status='succeeded') ok from jobs where workflow_id is not null group by workflow_id) w" | tee /tmp/chaos-wf.$$
psql_ -c "select idempotency_key from jobs where idempotency_key like 'cron:%' order by 1" | python3 -c "
import sys,datetime
keys=[l.strip() for l in sys.stdin if l.strip()]
slots=sorted(datetime.datetime.fromisoformat(k.split(':',2)[2].replace('Z','+00:00')) for k in keys)
gaps=[(a,b) for a,b in zip(slots,slots[1:]) if (b-a).total_seconds()!=2]
print(f'cron slots fired: {len(keys)}   duplicates: {len(keys)-len(set(keys))}   gaps: {len(gaps)}')
sys.exit(1 if (gaps or len(keys)!=len(set(keys)) or len(keys)<5) else 0)" | tee /tmp/chaos-cron.$$
cron_rc=${PIPESTATUS[1]}
grep -q "succeeded: $JOBS   dead/failed: 0   not finished: 0" /tmp/chaos-jobs.$$ && jobs_ok=1 || jobs_ok=0
grep -q "workflows succeeded: $WORKFLOWS of $WORKFLOWS   steps stuck (waiting/cancelled/other): 0" /tmp/chaos-wf.$$ && wf_ok=1 || wf_ok=0
grep -q "step runs recovered (attempts>1): 0\$" /tmp/chaos-wf.$$ && echo "WARNING: no workflow step was interrupted by a kill, so this run proves little about workflow recovery (raise WORKFLOWS)"
rm -f /tmp/chaos-jobs.$$ /tmp/chaos-cron.$$ /tmp/chaos-wf.$$

# Webhooks: give the relays time to drain, then compare what the sink holds with what the database says was owed.
EMITTING=$(psql_ -c "select count(*) from jobs where emit_events and tenant_id='chaos' and status in ('succeeded','failed','dead','cancelled')")
for _ in $(seq 90); do
  LEFT=$(psql_ -c "select count(*) from outbox where status = 'pending'")
  [ "$LEFT" = 0 ] && break; sleep 2
done
psql_ -c "select event_id from outbox o join webhook_endpoints e on e.id = o.endpoint_id where e.tenant_id='chaos' and o.status='delivered' order by 1" > /tmp/chaos-owed.$$
curl -fsS "$SINK/ids" | sed '/^$/d' | sort > /tmp/chaos-got.$$
SSTATS=$(curl -fsS "$SINK/stats")
OWED=$(wc -l < /tmp/chaos-owed.$$); MISSING=$(comm -23 /tmp/chaos-owed.$$ /tmp/chaos-got.$$ | wc -l); EXTRA=$(comm -13 /tmp/chaos-owed.$$ /tmp/chaos-got.$$ | wc -l)
DEADEV=$(psql_ -c "select count(*) from outbox where status='dead'")
echo "webhooks: events owed (jobs that finished and opted in): $EMITTING   delivered rows: $OWED   missing at the sink: $MISSING   unknown to the database: $EXTRA   dead-lettered: $DEADEV"
echo "          sink: $SSTATS"
RETRIED=$(psql_ -c "select count(*) from outbox where attempts > 1")
echo "          events that needed more than one attempt (a relay was killed holding them): $RETRIED"
[ "$RETRIED" = 0 ] && echo "WARNING: no relay was interrupted holding events, so this run proves little about relay recovery (raise KILL_SECONDS or SINK_DELAY)"
rm -f /tmp/chaos-owed.$$ /tmp/chaos-got.$$
wh_ok=0
if [ "$OWED" = "$EMITTING" ] && [ "$MISSING" = 0 ] && [ "$EXTRA" = 0 ] && [ "$DEADEV" = 0 ] && \
   [ "$(echo "$SSTATS" | jget "d['bad_signatures']+d['malformed']")" = 0 ]; then wh_ok=1; fi
if [ -n "${CSV:-}" ]; then   # machine-readable summary of this run, for the charts
  read -r succ rec <<<"$(psql_ -F' ' -c "select count(*) filter (where status='succeeded'), count(*) filter (where attempts>1) from jobs where type='sleep' and workflow_id is null")"
  read -r slots dup <<<"$(psql_ -F' ' -c "select count(*), count(*)-count(distinct idempotency_key) from jobs where idempotency_key like 'cron:%'")"
  printf '{"jobs": %s, "succeeded": %s, "recovered": %s, "kills": %s, "cron_slots": %s, "cron_duplicates": %s}\n' \
    "$JOBS" "$succ" "$rec" "$kills" "$slots" "$dup" > "${CSV%.csv}.summary.json"
fi
if [ "$jobs_ok" = 1 ] && [ "$wf_ok" = 1 ] && [ "$cron_rc" = 0 ] && [ "$wh_ok" = 1 ]; then echo "PASS: nothing lost, no workflow stranded, nothing double-fired, every webhook event delivered"; else echo "FAIL"; exit 1; fi
