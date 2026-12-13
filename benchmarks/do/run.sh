#!/usr/bin/env bash
#
# Runs a benchmark on DigitalOcean from your own machine: the same steps as the Benchmark workflow,
# driven from here over SSH. See benchmarks/README.md ("Running on DigitalOcean from a laptop").
#
#   export DIGITALOCEAN_ACCESS_TOKEN=...
#   benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile standard
#
# Options:
#   --image REF          published node image the droplets pull, e.g. zetaplusae/candybox:0.1.2
#   --local-image TAG    a linux/amd64 image on this machine, uploaded to the droplets instead
#   --profile NAME       quick or standard [quick]
#   --tuning NAME        a tuning set from benchmarks/tunings, e.g. tuned [none: shipped defaults]
#   --region SLUG        [nyc1]
#   --storage-size SLUG  [so-4vcpu-32gb]
#   --client-size SLUG   [c-8]
#   --meta-size SLUG     [s-2vcpu-4gb]
#   --label NAME         names the results [the image's version, e.g. 0.1.2, else local-<time>]
#   --baseline PATH      results directory or summary.json of an earlier run to compare with
#   --out DIR            results directory [benchmarks/results/do-<label>]
#   --keep               leave the droplets running (they cost money until deleted)
#
# Needs bash 4+, doctl, jq, ssh, ssh-keygen, curl, python3 and Go (to build warp); Docker only with
# --local-image. The droplets are deleted when the script ends, also on failure or Ctrl-C.
set -euo pipefail

if (( BASH_VERSINFO[0] < 4 )); then
  echo "bash 4 or later is needed (macOS: brew install bash)" >&2
  exit 1
fi

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
HARNESS=$(cd "${HERE}/.." && pwd)
# shellcheck source=../lib/common.sh
source "${HARNESS}/lib/common.sh"
# shellcheck source=../versions.env
source "${HARNESS}/versions.env"

image="" local_image="" profile=quick label="" baseline="" out="" keep=false tuning=""
export REGION=nyc1 STORAGE_SIZE=so-4vcpu-32gb CLIENT_SIZE=c-8 META_SIZE=s-2vcpu-4gb
while [[ $# -gt 0 ]]; do
  case "$1" in
    --image) image=$2; shift 2 ;;
    --local-image) local_image=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    --tuning) tuning=$2; shift 2 ;;
    --region) REGION=$2; shift 2 ;;
    --storage-size) STORAGE_SIZE=$2; shift 2 ;;
    --client-size) CLIENT_SIZE=$2; shift 2 ;;
    --meta-size) META_SIZE=$2; shift 2 ;;
    --label) label=$2; shift 2 ;;
    --baseline) baseline=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    --keep) keep=true; shift ;;
    -h|--help) sed -n '3,25p' "$0"; exit 0 ;;
    *) die "unknown argument: $1 (see --help)" ;;
  esac
done

[[ -n "${DIGITALOCEAN_ACCESS_TOKEN:-}" ]] || die "set DIGITALOCEAN_ACCESS_TOKEN"
export DIGITALOCEAN_ACCESS_TOKEN
[[ -n "${image}" && -z "${local_image}" || -z "${image}" && -n "${local_image}" ]] \
  || die "give exactly one of --image and --local-image"
[[ -f "${HARNESS}/profiles/${profile}.conf" ]] || die "no profile named '${profile}'"
if [[ -n "${tuning}" ]]; then
  [[ "${tuning}" =~ ^[a-z0-9-]+$ && -f "${HARNESS}/tunings/${tuning}.conf" ]] || die "no tuning named '${tuning}'"
  export TUNING=${tuning}
fi
for tool in doctl jq ssh ssh-keygen curl python3 go tar gzip; do
  command -v "${tool}" > /dev/null || die "${tool} is not installed"
done
[[ -z "${local_image}" ]] || command -v docker > /dev/null || die "docker is not installed"
case "${profile}" in standard) export MIN_STORAGE_DISK_GB=300 ;; *) export MIN_STORAGE_DISK_GB=50 ;; esac

if [[ -z "${label}" ]]; then
  tag=${image##*:}
  if [[ -n "${image}" && "${image}" == *:* && "${tag}" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+([-.][A-Za-z0-9.-]+)?$ ]]; then
    label=${tag#v}
  else
    label="local-$(date -u +%Y%m%dT%H%M%SZ)"
  fi
  # A tuned run must never be mistaken for the release's default-settings result.
  [[ -z "${tuning}" ]] || label="${label}-${tuning}"
fi
[[ "${label}" =~ ^[A-Za-z0-9._-]+$ ]] || die "invalid label '${label}'"
out=${out:-${HARNESS}/results/do-${label}}
mkdir -p "${out}"
out=$(cd "${out}" && pwd)

BENCH_LABEL="candybox-bench-laptop-$(date +%s)"
export BENCH_LABEL
BENCH_WORK=$(mktemp -d "${TMPDIR:-/tmp}/candybox-bench.XXXXXX")
export BENCH_WORK
cluster="${HERE}/cluster.sh"

# warp twice: for the client droplet (linux/amd64) and for this machine (to summarize the data).
gopath=$(go env GOPATH)
gopath=${gopath%%:*}
build_warp() {
  local goos=$1 goarch=$2
  GOBIN="" GOOS="${goos}" GOARCH="${goarch}" CGO_ENABLED=0 GOTOOLCHAIN=auto \
    go install "github.com/minio/warp@${WARP_VERSION}" >&2
  if [[ "${goos}/${goarch}" == "$(go env GOOS)/$(go env GOARCH)" ]]; then
    echo "${gopath}/bin/warp"
  else
    echo "${gopath}/bin/${goos}_${goarch}/warp"
  fi
}
log "building warp ${WARP_VERSION}"
remote_warp=$(build_warp linux amd64)
local_warp=$(build_warp "$(go env GOOS)" "$(go env GOARCH)")
[[ -x "${remote_warp}" && -x "${local_warp}" ]] || die "warp build failed"
# Copy it now, so a later warp build of another version cannot change what this run uses.
cp "${remote_warp}" "${BENCH_WORK}/warp-linux-amd64"
cp "${local_warp}" "${BENCH_WORK}/warp"

image_arg=${image}
if [[ -n "${local_image}" ]]; then
  arch=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "${local_image}") \
    || die "no local image ${local_image}"
  [[ "${arch}" == linux/amd64 ]] \
    || die "${local_image} is ${arch}; build it with: docker build --platform linux/amd64 --target node -t ${local_image} ."
  log "saving ${local_image}"
  docker tag "${local_image}" candybox:bench
  docker save candybox:bench | gzip -1 > "${BENCH_WORK}/candybox-image.tar.gz"
  image_arg="${BENCH_WORK}/candybox-image.tar.gz"
fi

"${cluster}" preflight

created=false
# shellcheck disable=SC2329  # called by the EXIT trap
finish() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "${created}" == true ]]; then
    "${cluster}" collect "${out}" || true
    if [[ "${keep}" == true ]]; then
      log "droplets kept. Delete them with: BENCH_LABEL=${BENCH_LABEL} ${cluster} teardown"
      log "SSH key and inventory: ${BENCH_WORK}"
    else
      "${cluster}" teardown || log "TEARDOWN FAILED: delete the resources tagged ${BENCH_LABEL} in the DigitalOcean console"
      rm -rf "${BENCH_WORK}"
    fi
  else
    rm -rf "${BENCH_WORK}"
  fi
  exit "${status}"
}
trap finish EXIT
trap 'exit 130' INT TERM

log "run ${BENCH_LABEL}: if this machine stops before the end, delete the droplets with"
log "  BENCH_LABEL=${BENCH_LABEL} ${cluster} teardown"
created=true   # from here on, something may exist that needs deleting
"${cluster}" create
"${cluster}" prepare "${image_arg}" "${BENCH_WORK}/warp-linux-amd64"
"${cluster}" measure "${out}"
"${cluster}" start

tuning_settings='[]'
if [[ -n "${tuning}" ]]; then
  tuning_settings=$(grep -E '^[a-z]+ ' "${HARNESS}/tunings/${tuning}.conf" | jq -R . | jq -s .)
fi
jq -n --arg label "${label}" --arg ref "${image:-${local_image}}" --arg profile "${profile}" \
  --arg tuning "${tuning:-default}" --argjson tuning_settings "${tuning_settings}" \
  --arg region "${REGION}" --arg storage "${STORAGE_SIZE}" --arg client "${CLIENT_SIZE}" \
  --arg meta "${META_SIZE}" --arg warp "${WARP_VERSION}" --arg bk "${BOOKKEEPER_IMAGE}" \
  --arg zk "${ZOOKEEPER_IMAGE}" --arg started "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  '{mode: "digitalocean", label: $label, ref: $ref, profile: $profile, tuning: $tuning,
    tuning_settings: $tuning_settings, region: $region,
    storage_size: $storage, client_size: $client, meta_size: $meta, storage_hosts: 3,
    warp_version: $warp, bookkeeper_image: $bk, zookeeper_image: $zk, started_at: $started,
    launched_from: "benchmarks/do/run.sh"}' > "${out}/meta.json"

status=0
"${cluster}" run "${profile}" "${out}" || status=$?
python3 "${HARNESS}/summarize.py" "${out}" --warp "${BENCH_WORK}/warp" \
  ${baseline:+--baseline "${baseline}"} || { log "summarize reported problems"; [[ ${status} -ne 0 ]] || status=1; }

archive="$(dirname "${out}")/candybox-benchmark-${label}.tar.gz"
COPYFILE_DISABLE=1 tar -C "${out}" -czf "${archive}" .
log "summary: ${out}/summary.md"
log "archive: ${archive}"
if [[ -z "${tuning}" && "${label}" =~ ^[0-9]+\.[0-9]+\.[0-9]+ ]]; then
  log "to attach it to the release: gh release upload v${label} ${archive}"
fi
exit "${status}"
