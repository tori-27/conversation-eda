#!/usr/bin/env bash
# Runs a fixed matrix of chaos scenarios against the CURRENT code and records what
# the checker finds. Run it once before a phase and once after: same seed, same
# load, comparable numbers.
#
#   make baseline                 # → docs/baseline/phase1/
#   make baseline LABEL=phase2    # → docs/baseline/phase2/
#
# Each scenario starts its own service instance on $BASELINE_PORT (default 3002) with
# its own fault-injection settings, so your `make dev` on :3000 and your .env stay as
# they are. Prometheus scrapes :3002 too, so the Grafana screenshot shows that instance.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:-phase1}
PORT=${BASELINE_PORT:-3002}
CHAOS_ARGS=${CHAOS_ARGS:-"--conversations 200 --rounds 3 --concurrency 20 --seed 42"}
OUT=docs/baseline/$LABEL
API=http://localhost:$PORT
GRAFANA=${GRAFANA_URL:-http://localhost:3001}
CHROME=${CHROME:-"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"}

# name | writers | service env (on top of .env)
SCENARIOS=(
  "01-control-1-writer|1|"
  "02-concurrent-writers|2|"
  "03-race-delay|2|RACE_DELAY_MS=50"
  "04-before-commit-fail|2|PUBLISH_MODE=before_commit FAIL_RATE=0.2"
  "05-before-commit-jitter|2|PUBLISH_MODE=before_commit PUBLISH_JITTER_MS=50"
  "06-after-commit-jitter|2|PUBLISH_MODE=after_commit PUBLISH_JITTER_MS=50"
  "07-after-commit-fail|2|PUBLISH_MODE=after_commit FAIL_RATE=0.2"
)
ONLY=${ONLY:-} # e.g. ONLY=06 runs only scenarios whose name contains 06

mkdir -p "$OUT/logs" "$OUT/img"
if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  echo "Port $PORT is busy; set BASELINE_PORT." >&2
  exit 1
fi

echo "Building the service..."
pnpm --silent --filter @conversations-eda/conversations-api build

SVC_PID=
stop_service() {
  if [[ -n $SVC_PID ]]; then
    kill "$SVC_PID" 2>/dev/null || true
    wait "$SVC_PID" 2>/dev/null || true
    SVC_PID=
  fi
}
trap stop_service EXIT

# Sum all samples of a metric (optionally filtered by a label substring) from /metrics.
metric() {
  local name=$1 filter=${2:-}
  awk -v n="$name" -v f="$filter" '
    $1 ~ ("^" n "({|$)") && index($1, f) { s += $2 } END { printf "%d", s }' "$3"
}

for spec in "${SCENARIOS[@]}"; do
  IFS='|' read -r name writers knobs <<<"$spec"
  [[ -n $ONLY && $name != *$ONLY* ]] && continue
  echo
  echo "=== $name: writers=$writers ${knobs:-(all knobs 0)}"

  # Every knob is set explicitly, so values in .env do not leak into the experiment.
  env PORT="$PORT" RACE_DELAY_MS=0 FAIL_RATE=0 PUBLISH_JITTER_MS=0 \
    PUBLISH_MODE=before_commit $knobs \
    node --env-file=.env services/conversations-api/dist/main.js \
    >"$OUT/logs/$name.service.log" 2>&1 &
  SVC_PID=$!
  for _ in $(seq 60); do
    curl -fs "$API/health" >/dev/null 2>&1 && break
    sleep 0.5
  done
  curl -fs "$API/health" >/dev/null || { echo "service did not start, see $OUT/logs/$name.service.log" >&2; exit 1; }

  # shellcheck disable=SC2086
  pnpm --silent --filter @conversations-eda/chaos start --api "$API" --writers "$writers" $CHAOS_ARGS \
    | tee "$OUT/logs/$name.chaos.log"
  run_id=$(sed -n 's/.*make checker RUN_ID=//p' "$OUT/logs/$name.chaos.log")

  pnpm --silent --filter @conversations-eda/checker start --run-id "$run_id" \
    --out "$PWD/$OUT/$name.checker.json" | tee "$OUT/logs/$name.checker.log"

  # What the service itself counted (ground truth the checker cannot see).
  m=$(mktemp)
  curl -fs "$API/metrics" >"$m"
  cat >"$OUT/$name.service.json" <<JSON
{
  "scenario": "$name",
  "writers": $writers,
  "knobs": "${knobs:-none}",
  "runId": "$run_id",
  "phantomEvents": $(metric conversations_phantom_events_total "" "$m"),
  "lostEvents": $(metric conversations_lost_events_total "" "$m"),
  "serverLostUpdates": $(metric conversations_lost_updates_total "" "$m"),
  "rollbacks": $(metric conversations_transactions_total 'outcome="rollback"' "$m"),
  "commits": $(metric conversations_transactions_total 'outcome="commit"' "$m"),
  "eventsPublished": $(metric conversations_events_published_total "" "$m"),
  "http5xx": $(metric http_requests_total 'status="500"' "$m")
}
JSON
  rm -f "$m"

  # Grafana screenshot: wait for 2 scrapes so the panels show this instance.
  if [[ -x $CHROME ]] && curl -fs "$GRAFANA/api/health" >/dev/null 2>&1; then
    sleep 12
    "$CHROME" --headless=old --disable-gpu --hide-scrollbars --window-size=1600,1900 \
      --virtual-time-budget=30000 --run-all-compositor-stages-before-draw --screenshot="$PWD/$OUT/img/$name.png" \
      "$GRAFANA/d/conversations-phase1/?orgId=1&kiosk&from=now-5m&to=now&refresh=&var-instance=host.docker.internal:$PORT" \
      >/dev/null 2>&1 || echo "(screenshot failed)"
  else
    echo "(no Chrome or Grafana: skipping screenshot; make obs-up)"
  fi

  stop_service
done

node scripts/baseline-report.mjs "$OUT"
echo
echo "Done: $OUT/results.md"
