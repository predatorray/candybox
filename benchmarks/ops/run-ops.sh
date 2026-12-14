#!/usr/bin/env bash
#
# Runs one OpsBench test (copy, rename or delete-prefix; see OpsBench.java) against a cluster,
# with the benchmarked image's own client jars, in a JDK container with host networking.
#
#   run-ops.sh --image IMAGE --zk HOST:PORT --out FILE.json -- TEST [OPTIONS]
#
# IMAGE must be present in the local Docker (the Candybox node image under test); its
# /opt/candybox/lib is copied out once per image id.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../lib/common.sh
source "${HERE}/../lib/common.sh"
# shellcheck source=../versions.env
source "${HERE}/../versions.env"

image="" zk="" out=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --image) image=$2; shift 2 ;;
    --zk) zk=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    --) shift; break ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ -n "${image}" && -n "${zk}" && -n "${out}" && $# -ge 1 ]] \
  || die "usage: run-ops.sh --image IMAGE --zk HOST:PORT --out FILE -- TEST [OPTIONS]"

id=$(docker image inspect --format '{{.Id}}' "${image}") || die "image ${image} not found"
lib="${OPS_CACHE:-${TMPDIR:-/tmp}/candybox-ops}/${id#sha256:}"
if [[ ! -d "${lib}/lib" ]]; then
  mkdir -p "${lib}"
  container=$(docker create "${image}")
  docker cp "${container}:/opt/candybox/lib" "${lib}/lib.partial" > /dev/null
  docker rm "${container}" > /dev/null
  mv "${lib}/lib.partial" "${lib}/lib"
fi

mkdir -p "$(dirname "${out}")"
out_dir=$(cd "$(dirname "${out}")" && pwd)
docker run --rm --network host \
  -v "${lib}/lib:/cblib:ro" -v "${HERE}:/ops:ro" -v "${out_dir}:/out" \
  "${JDK_IMAGE}" java -Dlogback.configurationFile=/ops/logback.xml -cp '/cblib/*' \
  /ops/OpsBench.java --zk "${zk}" --out "/out/$(basename "${out}")" "$@"
