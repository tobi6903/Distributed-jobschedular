#!/bin/bash
# Measures workflows: throughput of dependency-gated steps next to plain jobs, and the latency of a step-to-step hop.
# Runs the Go benchmarks in test/integration (BenchmarkDrainPlainJobs, BenchmarkDrainWorkflows, BenchmarkChainHop) RUNS
# times against one Postgres and writes docs/perf/data/workflows.csv (bench, run, metric, value).
#
#   ./scripts/perf-workflows.sh                 # about 7 minutes; starts its own Postgres 16 (fsync on) in Docker
#   TEST_DATABASE_URL=... ./scripts/perf-workflows.sh   # or use a server you provide
#
# Variables: RUNS (5). The benchmarks need a database that allows many connections (max_connections=300).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; export PATH="$HOME/sdk/go/bin:$PATH"
RUNS=${RUNS:-5}; OUT="$ROOT/docs/perf/data/workflows.csv"; mkdir -p "$(dirname "$OUT")"
if [ -z "${TEST_DATABASE_URL:-}" ]; then
  docker rm -f perf-wf-pg >/dev/null 2>&1 || true
  docker run -d --name perf-wf-pg -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:55438:5432 postgres:16 -c max_connections=300 >/dev/null
  trap 'docker rm -f perf-wf-pg >/dev/null 2>&1 || true' EXIT
  for _ in $(seq 40); do docker exec perf-wf-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
  export TEST_DATABASE_URL='postgres://postgres:postgres@localhost:55438/postgres?sslmode=disable'
fi
export REQUIRE_TEST_DB=1
echo "bench,run,metric,value" > "$OUT"
for run in $(seq "$RUNS"); do
  (cd "$ROOT" && go test -run '^$' -bench 'DrainPlainJobs|DrainWorkflows|ChainHop' -benchtime 1x ./test/integration/ 2>&1) |
    grep '^Benchmark' | awk -v r="$run" '{n=$1; sub(/-[0-9]+$/,"",n); for (i=3;i<NF;i+=2) if ($(i+1) != "ns/op") print n","r","$(i+1)","$i}' >> "$OUT"
  echo "run $run/$RUNS done"
done
echo "wrote $OUT"
