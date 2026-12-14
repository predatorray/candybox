#!/usr/bin/env bash
#
# Runs a benchmark profile against a whole Candybox cluster on this machine: ZooKeeper, three
# bookies, three nodes and three S3 gateways, started by host/services.sh with distinct ports. It
# tests the harness and gives rough numbers; one machine's numbers are not comparable with the
# DigitalOcean runs. See benchmarks/README.md.
#
#   benchmarks/local.sh [PROFILE] [--tuning NAME] [--out DIR] [--keep]
#
#   PROFILE   a name in benchmarks/profiles (quick, standard) or a file path [quick]
#   --tuning  a name in benchmarks/tunings or a file path; its kernel (sysctl) lines are not applied
#             here, because this machine is shared [none: the shipped defaults]
#   --out     results directory [benchmarks/results/local-<UTC time>]
#   --keep    leave the cluster running afterwards (clean up with: host/services.sh clean)
#
# Environment:
#   CANDYBOX_IMAGE  node image to test [candybox:bench]; build one with
#                   docker build --target node -t candybox:bench .
#   WARP            warp binary [warp on PATH]; install with
#                   go install github.com/minio/warp@<WARP_VERSION from versions.env>
#   BENCH_DATA_DIR  where ZooKeeper and bookie data go [~/.cache/candybox-bench]
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib/common.sh
source "${HERE}/lib/common.sh"
# shellcheck source=versions.env
source "${HERE}/versions.env"

profile=quick out="" keep=false tuning=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) out=$2; shift 2 ;;
    --keep) keep=true; shift ;;
    --tuning) tuning=$2; shift 2 ;;
    -*) die "unknown option $1" ;;
    *) profile=$1; shift ;;
  esac
done
[[ -f "${profile}" ]] || profile="${HERE}/profiles/${profile}.conf"
[[ -f "${profile}" ]] || die "no such profile: ${profile}"
out=${out:-${HERE}/results/local-$(date -u +%Y%m%dT%H%M%SZ)}
tuning_name=default
if [[ -n "${tuning}" ]]; then
  [[ -f "${tuning}" ]] || tuning="${HERE}/tunings/${tuning}.conf"
  [[ -f "${tuning}" ]] || die "no such tuning: ${tuning}"
  tuning_name=$(basename "${tuning}" .conf)
  TUNING_FILE=$(cd "$(dirname "${tuning}")" && pwd)/$(basename "${tuning}")
  export TUNING_FILE
fi

export CANDYBOX_IMAGE=${CANDYBOX_IMAGE:-candybox:bench}
export BENCH_DATA_DIR=${BENCH_DATA_DIR:-${XDG_CACHE_HOME:-${HOME}/.cache}/candybox-bench}
export ZK_CONNECT=127.0.0.1:2181
export BOOKIE_ALLOW_LOOPBACK=true
export BOOKIE_HEAP=${BOOKIE_HEAP:-512m} BOOKIE_DIRECT=${BOOKIE_DIRECT:-512m}
export NODE_HEAP_OPTS=${NODE_HEAP_OPTS:--Xms512m -Xmx512m}
export GATEWAY_HEAP_OPTS=${GATEWAY_HEAP_OPTS:--Xms1g -Xmx1g}
WARP=${WARP:-$(command -v warp || true)}
[[ -x "${WARP}" ]] || die "warp not found; set WARP or: go install github.com/minio/warp@${WARP_VERSION}"
docker image inspect "${CANDYBOX_IMAGE}" > /dev/null 2>&1 \
  || die "image ${CANDYBOX_IMAGE} not found; build it with: docker build --target node -t ${CANDYBOX_IMAGE} ."

services="${HERE}/host/services.sh"
mkdir -p "${out}" "${BENCH_DATA_DIR}"
out=$(cd "${out}" && pwd)

# Checked before the EXIT trap is set, so a refused start leaves the other run alone.
if [[ -n "$(docker ps -aq --filter label=candybox-bench=1)" ]]; then
  die "benchmark containers already exist (another run, or one kept with --keep); remove them with: ${services} clean"
fi

# shellcheck disable=SC2329  # called by the EXIT trap
finish() {
  local status=$?
  "${services}" logs "${out}/logs/localhost" || true
  if [[ "${keep}" != true ]]; then "${services}" clean || true; fi
  exit "${status}"
}
trap finish EXIT

"${services}" clean
"${services}" zookeeper
"${services}" bk-init
for i in 1 2 3; do "${services}" bookie "${i}" 127.0.0.1 $((3180 + i)) $((7999 + i)); done
"${services}" wait-bookies 3
for i in 1 2 3; do "${services}" node "${i}" 127.0.0.1 $((9699 + 10 * i)) $((9700 + 10 * i)); done
for i in 1 2 3; do "${services}" wait-ready "http://127.0.0.1:$((9700 + 10 * i))/readyz"; done

WARP_ACCESS_KEY=bench
WARP_SECRET_KEY=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
export WARP_ACCESS_KEY WARP_SECRET_KEY
credentials="${BENCH_DATA_DIR}/credentials.properties"
printf 's3.key.%s.secret = %s\ns3.key.%s.principal = User:bench\n' \
  "${WARP_ACCESS_KEY}" "${WARP_SECRET_KEY}" "${WARP_ACCESS_KEY}" > "${credentials}"
hosts=""
for i in 1 2 3; do
  "${services}" gateway "${i}" "${credentials}" $((9701 + 10 * i)) $((9702 + 10 * i))
  hosts+="${hosts:+,}127.0.0.1:$((9701 + 10 * i))"
done
for i in 1 2 3; do "${services}" wait-ready "http://127.0.0.1:$((9702 + 10 * i))/readyz"; done

"${HERE}/host/sysinfo.sh" "${out}/env/localhost"
cat > "${out}/meta.json" <<JSON
{
  "mode": "local",
  "profile": "$(basename "${profile}" .conf)",
  "tuning": "${tuning_name}",
  "tuning_settings": $(if [[ -n "${tuning}" ]]; then grep -E '^(node|gateway|bookie) ' "${tuning}" | jq -R . | jq -s .; else echo '[]'; fi),
  "candybox_image": "${CANDYBOX_IMAGE}",
  "candybox_image_id": "$(docker image inspect --format '{{.Id}}' "${CANDYBOX_IMAGE}")",
  "warp_version": "${WARP_VERSION}",
  "bookkeeper_image": "${BOOKKEEPER_IMAGE}",
  "zookeeper_image": "${ZOOKEEPER_IMAGE}",
  "started_at": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
JSON

status=0
"${HERE}/run-profile.sh" --warp "${WARP}" --hosts "${hosts}" --profile "${profile}" --out "${out}" \
  --zk "${ZK_CONNECT}" --candybox-image "${CANDYBOX_IMAGE}" \
  --warmup "${WARMUP:-30s}" || status=$?
python3 "${HERE}/summarize.py" "${out}" || status=$?
log "results in ${out}"
exit "${status}"
