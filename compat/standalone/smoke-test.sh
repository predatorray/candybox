#!/usr/bin/env bash
#
# Smoke-tests the single-container dev/test image (`docker build --target standalone`):
# starts it, waits for its Docker HEALTHCHECK (/readyz) to report healthy, then drives SigV4 S3
# through the published port with a dependency-free client (smoke_s3.py, Python 3 stdlib only).
#
#   compat/standalone/smoke-test.sh [image]      (default image: candybox:standalone)
#
# Environment overrides:
#   S3_PORT             host port for S3              (default: 19711)
#   READY_TIMEOUT_SECS  fail if not healthy in time   (default: 60, Testcontainers' default)
#
set -euo pipefail

IMAGE="${1:-candybox:standalone}"
S3_PORT="${S3_PORT:-19711}"
READY_TIMEOUT_SECS="${READY_TIMEOUT_SECS:-60}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAME="candybox-standalone-smoke-$$"
ACCESS_KEY="smoke-access"
SECRET_KEY="smoke-secret-key"

cleanup() {
  local rc=$?
  if [[ $rc -ne 0 ]]; then
    echo "--- container logs (tail) ---" >&2
    docker logs --tail 100 "$NAME" >&2 || true
  fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  exit $rc
}
trap cleanup EXIT

start=$(date +%s)
docker run -d --name "$NAME" -p "127.0.0.1:${S3_PORT}:9711" \
  --tmpfs /opt/candybox/data:uid=10001,gid=10001 \
  -e CANDYBOX_S3_ACCESS_KEY="$ACCESS_KEY" -e CANDYBOX_S3_SECRET_KEY="$SECRET_KEY" \
  -e CANDYBOX_S3_INITIAL_BUCKETS=preexisting \
  "$IMAGE" >/dev/null

status=""
while :; do
  status=$(docker inspect -f '{{.State.Health.Status}}' "$NAME")
  [[ "$status" == "healthy" ]] && break
  if [[ "$(docker inspect -f '{{.State.Running}}' "$NAME")" != "true" ]]; then
    echo "container exited before becoming healthy" >&2; exit 1
  fi
  if (( $(date +%s) - start >= READY_TIMEOUT_SECS )); then
    echo "not healthy after ${READY_TIMEOUT_SECS}s (health: $status)" >&2; exit 1
  fi
  sleep 1
done
echo "healthy after $(( $(date +%s) - start ))s"

[[ "$(docker inspect -f '{{.Config.User}}' "$NAME")" == "candybox" ]] \
  || { echo "image must run as the unprivileged candybox user" >&2; exit 1; }

python3 "$HERE/smoke_s3.py" "http://127.0.0.1:${S3_PORT}" "$ACCESS_KEY" "$SECRET_KEY" preexisting
echo "standalone image smoke test passed"
