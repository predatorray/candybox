# Shared helpers for the benchmark scripts. Source it; do not run it.
# shellcheck shell=bash

log() { printf '%s [bench] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# wait_for DESCRIPTION TIMEOUT_SECONDS COMMAND...: run COMMAND every 2 s until it succeeds.
wait_for() {
  local what=$1 timeout=$2 start
  shift 2
  start=$(date +%s)
  until "$@" > /dev/null 2>&1; do
    if (( $(date +%s) - start >= timeout )); then
      log "timed out after ${timeout}s waiting for ${what}"
      return 1
    fi
    sleep 2
  done
  log "${what}: ok"
}

# http_body_is URL EXPECTED: true when GET URL returns a body that starts with EXPECTED.
http_body_is() {
  local body
  body=$(curl -fsS --max-time 5 "$1") || return 1
  [[ "${body}" == "$2"* ]]
}
