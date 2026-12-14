#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ./fixtures.sh
unset COMPOSE_FILE COMPOSE_PROFILES
export COMPOSE_PROJECT_NAME="flowforge-proof-$$-$RANDOM"
export COMPOSE_ENV_FILES=/dev/null
mkdir -p reports/local
cleanup(){
  rc=$?
  if [ "$rc" != 0 ]; then docker compose logs --tail 38 api worker kafka anomaly-engine; fi
  docker compose down --remove-orphans -v
  exit "$rc"
}
trap cleanup EXIT
docker compose up -d --build --wait --wait-timeout 240
docker compose ps
docker compose exec -T worker sh -c 'TEST_DATABASE_URL="$DATABASE_URL" node apps/worker/test/leases.mjs'
node tests/live.mjs
docker compose exec -T anomaly-engine python -m unittest -v
docker compose exec -T anomaly-engine python benchmark.py | tee reports/local/benchmark.json
docker compose exec -T -e FLOW_SMOKE=1 anomaly-engine python smoke.py
bash chaos/kill_worker_test.sh
docker compose stop -t 35 worker
test "$(docker inspect --format '{{.State.ExitCode}}' "$(docker compose ps -aq worker)")" = 0
docker compose start worker
docker compose up --wait -d --wait-timeout 120
curl -fsS http://127.0.0.1:3010/api/dashboards/uid/flowforge >/dev/null
curl -fsS http://127.0.0.1:9091/api/v1/targets | node -e "let s='';process.stdin.on('data',c=>s+=c).on('end',()=>{if(JSON.parse(s).data.activeTargets.length!==3)process.exit(1)})"

