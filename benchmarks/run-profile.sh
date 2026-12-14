#!/usr/bin/env bash
#
# Runs one benchmark profile (profiles/*.conf) with warp against a set of S3 gateways. Runs on the
# load-generating host: the client droplet, or the developer's machine in local mode.
#
#   run-profile.sh --warp PATH --hosts HOST:PORT[,HOST:PORT...] --profile FILE --out DIR \
#                  [--warmup DURATION]   # discarded mixed warm-up before the first test [30s]; 0 skips it
#                  [--zk HOST:PORT --candybox-image IMAGE]   # needed by "ops" tests
#
# A test whose subcommand is "ops" runs ops/OpsBench.java (copy, rename or delete-prefix through
# the native client) instead of warp, writes OUT/ops/NAME.json, and ignores the "defaults" line.
#
# Credentials come from WARP_ACCESS_KEY and WARP_SECRET_KEY, so they stay out of process listings
# and logs. Writes OUT/warp/NAME.txt (warp's printed analysis), OUT/warp/NAME.json.zst (warp's data)
# and OUT/tests.tsv (name, exit status, start and end time, arguments). A failed test is recorded
# and the run goes on with the next one; the exit status is non-zero if any test failed.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib/common.sh
source "${HERE}/lib/common.sh"

warp="" hosts="" profile="" out="" warmup=30s zk="" candybox_image=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --warp) warp=$2; shift 2 ;;
    --hosts) hosts=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    --warmup) warmup=$2; shift 2 ;;
    --zk) zk=$2; shift 2 ;;
    --candybox-image) candybox_image=$2; shift 2 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ -x "${warp}" && -n "${hosts}" && -f "${profile}" && -n "${out}" ]] \
  || die "usage: run-profile.sh --warp PATH --hosts LIST --profile FILE --out DIR [--warmup DURATION]"
: "${WARP_ACCESS_KEY:?set WARP_ACCESS_KEY}" "${WARP_SECRET_KEY:?set WARP_SECRET_KEY}"
export WARP_ACCESS_KEY WARP_SECRET_KEY

mkdir -p "${out}/warp"
common=(--host "${hosts}" --host-select roundrobin --lookup path --region us-east-1 --no-color)
defaults=()
tests=()
while read -r name rest; do
  [[ -z "${name}" || "${name}" == \#* ]] && continue
  if [[ "${name}" == defaults ]]; then
    read -r -a defaults <<< "${rest}"
  else
    [[ "${name}" =~ ^[a-z0-9-]+$ ]] || die "bad test name '${name}' in ${profile}"
    tests+=("${name} ${rest}")
  fi
done < "${profile}"
[[ ${#tests[@]} -gt 0 ]] || die "no tests in ${profile}"

if [[ "${warmup}" != 0 ]]; then
  log "warm-up: mixed 1MiB for ${warmup} (discarded)"
  "${warp}" mixed "${common[@]}" "${defaults[@]}" --obj.size 1MiB --objects 500 --duration "${warmup}" \
    --bucket bench-warmup --benchdata "${out}/warp/warmup" > "${out}/warp/warmup.txt" 2>&1 \
    || die "warm-up failed; see ${out}/warp/warmup.txt"
  rm -f "${out}/warp/warmup.json.zst"
fi

printf 'test\tstatus\tstart\tend\targs\n' > "${out}/tests.tsv"
failed=0
for line in "${tests[@]}"; do
  read -r name subcommand args <<< "${line}"
  read -r -a extra <<< "${args}"
  if [[ "${subcommand}" == ops ]]; then log "test ${name}: ops ${args}"; else log "test ${name}: warp ${subcommand} ${defaults[*]} ${args}"; fi
  start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  status=0
  if [[ "${subcommand}" == ops ]]; then
    if [[ -z "${zk}" || -z "${candybox_image}" ]]; then
      log "test ${name} needs --zk and --candybox-image"
      status=2
    else
      mkdir -p "${out}/ops"
      "${HERE}/ops/run-ops.sh" --image "${candybox_image}" --zk "${zk}" \
        --out "${out}/ops/${name}.json" -- "${extra[@]}" > "${out}/ops/${name}.txt" 2>&1 || status=$?
    fi
  else
    "${warp}" "${subcommand}" "${common[@]}" "${defaults[@]}" "${extra[@]}" \
      --bucket "bench-${name}" --benchdata "${out}/warp/${name}" > "${out}/warp/${name}.txt" 2>&1 \
      || status=$?
  fi
  end=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  if [[ "${subcommand}" == ops ]]; then recorded="ops ${args}"; else recorded="${subcommand} ${defaults[*]} ${args}"; fi
  printf '%s\t%s\t%s\t%s\t%s\n' "${name}" "${status}" "${start}" "${end}" "${recorded}" >> "${out}/tests.tsv"
  if [[ ${status} -ne 0 ]]; then
    failed=$((failed + 1))
    log "test ${name} FAILED (exit ${status}); last lines:"
    tail -5 "${out}/warp/${name}.txt" "${out}/ops/${name}.txt" 2> /dev/null >&2 || true
  fi
done
log "${#tests[@]} tests, ${failed} failed"
[[ ${failed} -eq 0 ]]
