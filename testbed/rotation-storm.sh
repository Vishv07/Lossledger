#!/usr/bin/env bash
# Rotation storm: a deliberately extreme rotation rate, for calibration.
#
# READ THIS BEFORE QUOTING ANY NUMBER THIS PRINTS
# -----------------------------------------------
# The defaults below rotate the log file every 2.5 seconds. **No production
# log rotation does that.** logrotate runs hourly or daily. This scenario is a
# calibration extreme, not a realistic workload, and the large loss it produces
# must not be quoted as "collector X loses N percent of logs".
#
# What it measures
# ----------------
# A directory rotating on a bounded retention, against a collector tailing it.
# What arrives is the tail: the contents of the files still on disk when the
# run ends, confirmed by querying the arrival range directly. The collector
# reports zero deletions and zero errors throughout, because it never knew the
# intermediate files existed. Its books balance exactly while most of the
# stream was never read.
#
# That asymmetry is the point of this project: a component can only count the
# drops it notices. It is NOT, on this evidence, a collector defect.
#
# Every earlier number from this script is void
# ---------------------------------------------
# Measurements taken before 1 Dec 2026 were invalid. `lossledger emit` ignored
# -rate whenever -count was given, writing as fast as the disk allowed while
# printing the rate it was supposedly using. Every rotation interval derived
# from ROTATE_LINES/RATE was therefore fiction: arms described as 2s, 30s, 60s
# and 300s per rotation were all rotating milliseconds apart.
#
# That also explains why nothing moved the result. glob_minimum_cooldown_ms at
# 60000 or 1000, oldest_first on or off, two Vector versions 21 releases apart:
# all returned exactly keep x ROTATE_LINES. When files are created and deleted
# within milliseconds, no discovery setting can matter.
#
# The emitter is fixed (EmitNPaced). The open question is untouched: does a
# collector lose data when a log file is rotated and deleted at a *realistic*
# interval? Nothing here answers that yet.
#
# So: do not quote a loss figure from this script. Re-measure with the paced
# emitter, keep the two cooldown arms as a control, and add a -keep -1 arm,
# which must come back with zero loss or the harness is at fault.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
COMPOSE="$HERE/vector-clickhouse.compose.yaml"

export CANARY_DIR="${CANARY_DIR:-/tmp/ll-storm}"
export LOSSLEDGER_HMAC_KEY="${LOSSLEDGER_HMAC_KEY:-storm-key}"
CH="http://127.0.0.1:18123"

# Defaults are the parameters the recorded measurement used, so the result
# reproduces with no arguments.
EVENTS="${EVENTS:-24000}"
RATE="${RATE:-200}"
ROTATE_LINES="${ROTATE_LINES:-500}"
KEEP="${KEEP:-3}"
SETTLE_WAIT="${SETTLE_WAIT:-90}"

ch() { curl -s -u lossledger:lossledger --data-binary "$1" "$CH/"; }

# Vector's own books, from its internal_metrics source.
#
# This is the decisive measurement, not a diagnostic. The claim is that Vector
# reports a healthy collector while most of the lines are never read, and that
# claim is only as good as Vector's own counters. Reading them here means the
# evidence comes out of the reproduction rather than out of a note.
#
# An absent metric is a normal reading, not an error. Vector does not export
# vector_component_errors_total at all until something errors, so "no match"
# is exactly the healthy case and has to return 0 rather than fail. Under
# `set -euo pipefail` a non-matching grep returns 1, pipefail promotes it, and
# an earlier version of this function killed the run at the moment it was
# about to record a clean result.
vector_metric() {
  local name="$1" filter="${2:-}" body
  body=$(curl -s --max-time 5 "http://127.0.0.1:19598/metrics" 2>/dev/null) || body=""
  # The value is the token after the closing brace, not the last field.
  # Vector's exporter appends a millisecond timestamp, so $NF is that
  # timestamp: summing it reported 1795851123890 events read. Strip through
  # the final brace, then take the first token.
  printf '%s\n' "$body" \
    | { grep -E "^${name}\{" || true; } \
    | { if [ -n "$filter" ]; then grep -F "$filter" || true; else cat; fi; } \
    | sed 's/.*}[[:space:]]*//' \
    | awk '{s+=$1} END{printf "%d", s+0}'
}

run_once() {
  local label="$1" cooldown="$2"

  echo
  echo "=============================================================="
  echo " $label   glob_minimum_cooldown_ms = $cooldown"
  echo "=============================================================="

  # A clean pipeline each time. Without -v Vector's checkpoint survives and the
  # next run resumes mid-file, which would carry state across the comparison.
  docker compose -f "$COMPOSE" down -v >/dev/null 2>&1 || true
  rm -rf "$CANARY_DIR"; mkdir -p "$CANARY_DIR"

  # The only thing that differs between the two runs.
  sed -i.bak "s/^glob_minimum_cooldown_ms = .*/glob_minimum_cooldown_ms = $cooldown/" "$HERE/vector.toml"

  set -a; . "$HERE/versions.lock"; set +a
  docker compose -f "$COMPOSE" up -d >/dev/null 2>&1
  echo "  waiting for the pipeline to come up"
  for _ in $(seq 1 60); do
    ch "SELECT 1" >/dev/null 2>&1 && break
    sleep 2
  done

  # Wait for Vector itself, not just the store.
  #
  # An earlier version waited only for ClickHouse and then slept five seconds.
  # Vector starts after ClickHouse reports healthy and needs several more
  # seconds to initialise, so on a fifteen second run it read almost nothing
  # and the result was dominated by when the collector happened to start
  # rather than by the setting under test. Both arms of the comparison
  # returned the same number, which is how that was caught.
  echo "  waiting for vector to report healthy"
  local healthy=no
  for _ in $(seq 1 60); do
    if docker compose -f "$COMPOSE" ps --format '{{.Service}} {{.Health}}' 2>/dev/null | grep -q '^vector healthy'; then
      healthy=yes
      break
    fi
    sleep 2
  done
  # Refuse to measure rather than measure something else.
  #
  # This loop used to fall through on timeout and emit anyway. A broken
  # healthcheck (localhost resolving to ::1 while Vector binds IPv4) made it
  # fail forever, so every run quietly waited the full timeout and the
  # guarantee this wait exists to provide was gone, with nothing in the output
  # saying so. A harness that cannot confirm its own premise has no business
  # reporting a number.
  if [ "$healthy" != yes ]; then
    echo "  ABORT: vector never reported healthy, so a loss number from this run" >&2
    echo "         would measure the collector's startup, not its file discovery." >&2
    docker compose -f "$COMPOSE" logs --no-color --tail 30 vector >&2 2>/dev/null || true
    exit 1
  fi
  # Let the file source complete its first discovery pass before any file exists.
  sleep 8

  echo "  emitting $EVENTS events, rotating every $ROTATE_LINES lines, keeping $KEEP generations"
  local out epoch
  out=$("$REPO/lossledger" emit \
    -dir "$CANARY_DIR" -src storm -count "$EVENTS" -rate "$RATE" -i-know \
    -rotate-lines "$ROTATE_LINES" -keep "$KEEP" \
    -shapes 'plain=1.0' 2>&1)
  epoch=$(echo "$out" | grep -oE 'epoch=[0-9A-Z]+' | cut -d= -f2)
  echo "  epoch $epoch"

  # Every generation the emitter deleted is a file Vector may never have seen.
  local survivors
  survivors=$(ls "$CANARY_DIR" | wc -l | tr -d ' ')
  echo "  files left on disk afterwards: $survivors"

  echo "  waiting ${SETTLE_WAIT}s for Vector to finish delivering"
  sleep "$SETTLE_WAIT"

  local arrived
  arrived=$(ch "SELECT uniqExact(seq) FROM lossledger_canary WHERE kind='canary' AND ep='$epoch' FORMAT TabSeparated")
  arrived=${arrived:-0}

  # Scraped before teardown, because the next run's `down -v` destroys it.
  local v_read v_sent v_discarded v_errors v_files v_deleted
  v_read=$(vector_metric vector_component_received_events_total 'component_id="canary"')
  v_sent=$(vector_metric vector_component_sent_events_total 'component_id="clickhouse"')
  v_discarded=$(vector_metric vector_component_discarded_events_total)
  v_errors=$(vector_metric vector_component_errors_total)
  v_files=$(vector_metric vector_files_added_total)
  # Deletions noticed, against the roughly EVENTS/ROTATE_LINES generations the
  # emitter actually removed. This reads 0 while dozens are deleted, which is
  # the sharpest single number in the scenario.
  v_deleted=$(vector_metric vector_files_deleted_total)

  echo "  --- vector's own books ---"
  printf "    read by the file source : %s\n" "$v_read"
  printf "    sent to the sink        : %s\n" "$v_sent"
  printf "    discarded               : %s\n" "$v_discarded"
  printf "    errors                  : %s\n" "$v_errors"
  printf "    files deleted (noticed) : %s\n" "$v_deleted"
  printf "    files discovered        : %s   (of about %s created)\n" \
    "$v_files" "$(( EVENTS / ROTATE_LINES ))"
  if [ "$v_read" -gt 0 ] && [ "$v_discarded" -eq 0 ] && [ "$v_errors" -eq 0 ] \
     && [ "$arrived" -lt "$EVENTS" ]; then
    echo "    => balanced books: nothing dropped, nothing errored, $((EVENTS - arrived)) never read"
  fi

  echo
  echo "  --- verdict ---"
  # verify exits 40 on MISSING, which is the whole point of it. Under
  # set -e with pipefail that correct exit code would abort this script, so
  # the failure is absorbed here rather than by weakening the exit code.
  "$REPO/lossledger" verify -clickhouse "$CH" \
    -clickhouse-user lossledger -clickhouse-password lossledger \
    -src storm -epoch "$epoch" 2>&1 | sed -n '1,22p' | sed 's/^/  /' || true

  local lifetime
  lifetime=$(awk "BEGIN{printf \"%.1f\", ($KEEP + 1) * $ROTATE_LINES / $RATE}")
  echo "  each file lived about ${lifetime}s against a $((cooldown / 1000))s discovery interval"

  echo "$label|$cooldown|$EVENTS|$arrived|$epoch|$lifetime|$v_read|$v_discarded|$v_files" >> "$HERE/.storm-results"
}

main() {
  rm -f "$HERE/.storm-results"
  cd "$REPO" && go build -o lossledger ./cmd/lossledger

  run_once "default config" 60000
  run_once "tuned config"   1000

  echo
  echo "=============================================================="
  echo " RESULT"
  echo "=============================================================="
  printf "  %-16s %-10s %8s %8s %8s %8s %6s %6s\n" \
    "config" "cooldown" "emitted" "arrived" "lost" "v-read" "disc" "files"
  while IFS='|' read -r label cooldown emitted arrived _ lifetime v_read v_disc v_files; do
    printf "  %-16s %-10s %8s %8s %8s %8s %6s %6s   file lifetime ~%ss\n" \
      "$label" "${cooldown}ms" "$emitted" "$arrived" "$((emitted - arrived))" \
      "$v_read" "$v_disc" "$v_files" "$lifetime"
  done < "$HERE/.storm-results"
  echo
  echo "  v-read is Vector's own count of lines it read. Where it tracks arrived"
  echo "  and disc is 0, the collector's books balance and the loss is invisible"
  echo "  to every counter Vector exposes."

  # Leave the config as shipped, so a later reader sees the default.
  sed -i.bak "s/^glob_minimum_cooldown_ms = .*/glob_minimum_cooldown_ms = 60000/" "$HERE/vector.toml"
  rm -f "$HERE/vector.toml.bak"
  docker compose -f "$COMPOSE" down -v >/dev/null 2>&1 || true
}

main "$@"
