#!/usr/bin/env bash
#
# Starts and stops the benchmark cluster's services on one host. The DigitalOcean driver runs it on
# each droplet over SSH; benchmarks/local.sh runs it several times on one machine with distinct
# instance numbers and ports. Every service is a container with host networking, so nothing on the
# data path goes through Docker NAT.
#
#   services.sh zookeeper
#   services.sh bk-init
#   services.sh bookie   INSTANCE ADVERTISED_IP [PORT=3181] [STATS_PORT=8000]
#   services.sh node     NODE_ID  ADVERTISED_IP [PORT=9709] [HEALTH_PORT=9710]
#   services.sh gateway  INSTANCE CREDENTIALS_FILE [PORT=9711] [HEALTH_PORT=9712]
#   services.sh wait-bookies COUNT
#   services.sh wait-ready URL            # a /readyz endpoint
#   services.sh sysctl ROLE               # apply the tuning's sysctl lines for this host's role
#   services.sh logs OUT_DIR              # docker logs of every benchmark container
#   services.sh clean                     # remove every benchmark container and its data
#
# Environment (defaults in brackets):
#   ZK_CONNECT          ZooKeeper address for bookies, nodes and gateways [127.0.0.1:2181]
#   BENCH_DATA_DIR      host directory for ZooKeeper and bookie data [/var/lib/candybox-bench]
#   CANDYBOX_IMAGE      Candybox node image [candybox:bench]
#   BOOKKEEPER_IMAGE, ZOOKEEPER_IMAGE   default to the pins in benchmarks/versions.env
#   BOOKIE_HEAP         bookie heap, -Xms and -Xmx [1g]
#   BOOKIE_DIRECT       bookie max direct memory [1g]
#   NODE_HEAP_OPTS      JVM heap options of a node [-Xms512m -Xmx512m]
#   GATEWAY_HEAP_OPTS   JVM heap options of a gateway [-Xms512m -Xmx512m]
#   BOOKIE_ALLOW_LOOPBACK  set to true when bookies advertise 127.0.0.1 (local mode) [false]
#   TUNING_FILE         a tuning set (benchmarks/tunings/*.conf) whose settings override the defaults
#                       above for every service started [none: the shipped defaults]
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../lib/common.sh
source "${HERE}/../lib/common.sh"
if [[ -f "${HERE}/../versions.env" ]]; then
  # shellcheck source=../versions.env
  source "${HERE}/../versions.env"
fi

ZK_CONNECT=${ZK_CONNECT:-127.0.0.1:2181}
BENCH_DATA_DIR=${BENCH_DATA_DIR:-/var/lib/candybox-bench}
CANDYBOX_IMAGE=${CANDYBOX_IMAGE:-candybox:bench}
: "${BOOKKEEPER_IMAGE:?set BOOKKEEPER_IMAGE or provide versions.env}"
: "${ZOOKEEPER_IMAGE:?set ZOOKEEPER_IMAGE or provide versions.env}"
BOOKIE_HEAP=${BOOKIE_HEAP:-1g}
BOOKIE_DIRECT=${BOOKIE_DIRECT:-1g}
NODE_HEAP_OPTS=${NODE_HEAP_OPTS:--Xms512m -Xmx512m}
GATEWAY_HEAP_OPTS=${GATEWAY_HEAP_OPTS:--Xms512m -Xmx512m}
BOOKIE_ALLOW_LOOPBACK=${BOOKIE_ALLOW_LOOPBACK:-false}
TUNING_FILE=${TUNING_FILE:-}
if [[ -n "${TUNING_FILE}" && ! -f "${TUNING_FILE}" ]]; then
  die "no tuning file at ${TUNING_FILE}"
fi

# tuning ROLE: the tuning file's "ROLE KEY=VALUE" lines for one role, as KEY=VALUE lines.
# Roles: node, gateway and bookie (container environment), sysctl (kernel settings).
tuning() {
  [[ -n "${TUNING_FILE}" ]] || return 0
  local role kv
  while read -r role kv; do
    [[ -z "${role}" || "${role}" == \#* ]] && continue
    case "${role}" in node|gateway|bookie|sysctl|client) ;; *) die "unknown role '${role}' in ${TUNING_FILE}" ;; esac
    [[ "${kv}" =~ ^[A-Za-z_][A-Za-z0-9_.-]*= ]] || die "bad setting '${kv}' in ${TUNING_FILE}"
    [[ "${role}" == "$1" ]] && printf '%s\n' "${kv}"
  done < "${TUNING_FILE}"
}
# tuning_env ROLE: docker run arguments (-e KEY=VALUE ...) for one role, printed NUL-separated.
tuning_env() {
  local kv
  while IFS= read -r kv; do printf '%s\0%s\0' -e "${kv}"; done < <(tuning "$1")
}

LABEL=candybox-bench=1
BK_ENV=(
  -e "BK_zkServers=${ZK_CONNECT}"
  -e "BK_metadataServiceUri=zk://${ZK_CONNECT}/ledgers"
  -e "BK_zkLedgersRootPath=/ledgers"
)

run() {
  # run NAME DOCKER_RUN_ARGS...: replace any container of that name and start a new one.
  local name=$1
  shift
  docker rm -f "${name}" > /dev/null 2>&1 || true
  docker run -d --name "${name}" --label "${LABEL}" --network host --restart on-failure:3 "$@" > /dev/null
  log "started ${name}"
}

cmd_zookeeper() {
  mkdir -p "${BENCH_DATA_DIR}/zk/data" "${BENCH_DATA_DIR}/zk/datalog"
  run cb-bench-zk \
    -e ZOO_ADMINSERVER_ENABLED=false \
    -e ZOO_4LW_COMMANDS_WHITELIST=ruok,srvr,mntr \
    -v "${BENCH_DATA_DIR}/zk/data:/data" \
    -v "${BENCH_DATA_DIR}/zk/datalog:/datalog" \
    "${ZOOKEEPER_IMAGE}"
  local host=${ZK_CONNECT%:*} port=${ZK_CONNECT##*:}
  wait_for "ZooKeeper at ${ZK_CONNECT}" 120 \
    bash -c "exec 3<>/dev/tcp/${host}/${port} && printf ruok >&3 && grep -q imok <&3"
}

cmd_bk_init() {
  # Same as docker-compose.yml's bk-init: initnewcluster fails when the metadata already exists,
  # so fall back to confirming that it does.
  docker run --rm --network host "${BK_ENV[@]}" --entrypoint /bin/bash "${BOOKKEEPER_IMAGE}" -c \
    'python3 scripts/apply-config-from-env.py conf/bk_server.conf > /dev/null &&
     (bin/bookkeeper shell initnewcluster || bin/bookkeeper shell whatisinstanceid)' > /dev/null 2>&1 \
    || die "BookKeeper metadata init failed"
  log "BookKeeper metadata initialized"
}

cmd_bookie() {
  local instance=${1:?instance} address=${2:?advertised address} port=${3:-3181} stats=${4:-8000}
  local dir="${BENCH_DATA_DIR}/bookie-${instance}" extra=()
  mkdir -p "${dir}"
  mapfile -d '' -t extra < <(tuning_env bookie)
  run "cb-bench-bookie-${instance}" \
    "${BK_ENV[@]}" \
    -e "BK_advertisedAddress=${address}" \
    -e "BK_bookiePort=${port}" \
    -e "BK_prometheusStatsHttpPort=${stats}" \
    -e "BK_httpServerEnabled=false" \
    -e "BK_allowLoopback=${BOOKIE_ALLOW_LOOPBACK}" \
    -e "BOOKIE_MIN_HEAP_MEMORY=${BOOKIE_HEAP}" \
    -e "BOOKIE_MAX_HEAP_MEMORY=${BOOKIE_HEAP}" \
    -e "BOOKIE_MAX_DIRECT_MEMORY=${BOOKIE_DIRECT}" \
    -v "${dir}:/data/bookkeeper" \
    "${extra[@]}" \
    "${BOOKKEEPER_IMAGE}"
}

cmd_node() {
  local id=${1:?node id} address=${2:?advertised address} port=${3:-9709} health=${4:-9710} extra=()
  mapfile -d '' -t extra < <(tuning_env node)
  run "cb-bench-node-${id}" \
    -e "CANDYBOX_NODE_ID=${id}" \
    -e "CANDYBOX_ZOOKEEPER_CONNECT=${ZK_CONNECT}" \
    -e "CANDYBOX_SERVER_BIND=0.0.0.0:${port}" \
    -e "CANDYBOX_ADVERTISED=${address}:${port}" \
    -e "CANDYBOX_HEALTH_PORT=${health}" \
    -e "CANDYBOX_HEAP_OPTS=${NODE_HEAP_OPTS}" \
    "${extra[@]}" \
    "${CANDYBOX_IMAGE}" server /opt/candybox/conf/candybox.properties.example
}

cmd_gateway() {
  local instance=${1:?instance} credentials=${2:?credentials file} port=${3:-9711} health=${4:-9712} extra=()
  [[ -f "${credentials}" ]] || die "no credentials file at ${credentials}"
  mapfile -d '' -t extra < <(tuning_env gateway)
  run "cb-bench-gateway-${instance}" \
    -e "CANDYBOX_ZOOKEEPER_CONNECT=${ZK_CONNECT}" \
    -e "CANDYBOX_S3_BIND=0.0.0.0:${port}" \
    -e "CANDYBOX_HEALTH_PORT=${health}" \
    -e "CANDYBOX_HEAP_OPTS=${GATEWAY_HEAP_OPTS}" \
    -e "CANDYBOX_S3_AUTH_ENABLED=true" \
    -e "CANDYBOX_AUTH_CREDENTIALS_FILE=/etc/candybox/bench-credentials.properties" \
    -v "$(cd "$(dirname "${credentials}")" && pwd)/$(basename "${credentials}"):/etc/candybox/bench-credentials.properties:ro" \
    "${extra[@]}" \
    "${CANDYBOX_IMAGE}" s3-gateway /opt/candybox/conf/candybox-s3-gateway.properties.example
}

bookies_registered() {
  local want=$1 got
  got=$(docker run --rm --network host "${BK_ENV[@]}" --entrypoint /bin/bash "${BOOKKEEPER_IMAGE}" -c \
    'python3 scripts/apply-config-from-env.py conf/bk_server.conf > /dev/null &&
     bin/bookkeeper shell listbookies -rw 2>&1' | grep -c 'BookieID:' || true)
  [[ "${got}" -ge "${want}" ]]
}

cmd_wait_bookies() {
  local want=${1:?count}
  wait_for "${want} writable bookies" 300 bookies_registered "${want}"
}

cmd_wait_ready() {
  wait_for "${1:?url}" 300 http_body_is "$1" ready
}

# sysctl ROLE: apply the tuning's kernel settings on this host. "sysctl" lines apply to every host,
# "client" lines only to the load client. Needs root.
cmd_sysctl() {
  local role=${1:?role: storage, meta or client} kv applied=0
  while IFS= read -r kv; do
    sysctl -q -w "${kv}" || die "sysctl ${kv} failed"
    applied=$((applied + 1))
  done < <(tuning sysctl; [[ "${role}" == client ]] && tuning client)
  log "applied ${applied} kernel settings"
}

cmd_logs() {
  local out=${1:?output dir} name
  mkdir -p "${out}"
  for name in $(docker ps -a --filter "label=${LABEL}" --format '{{.Names}}'); do
    docker logs "${name}" > "${out}/${name}.log" 2>&1 || true
  done
}

cmd_clean() {
  local ids
  ids=$(docker ps -aq --filter "label=${LABEL}")
  if [[ -n "${ids}" ]]; then
    # shellcheck disable=SC2086
    docker rm -f ${ids} > /dev/null
  fi
  # Bookie and ZooKeeper files belong to the containers' users; delete them from a container so this
  # also works without root on the host.
  if [[ -d "${BENCH_DATA_DIR}" ]]; then
    docker run --rm -v "${BENCH_DATA_DIR}:/wipe" --entrypoint /bin/sh "${ZOOKEEPER_IMAGE}" \
      -c 'rm -rf /wipe/zk /wipe/bookie-*'
  fi
  log "removed benchmark containers and data"
}

command=${1:-}
shift || true
case "${command}" in
  zookeeper) cmd_zookeeper "$@" ;;
  bk-init) cmd_bk_init "$@" ;;
  bookie) cmd_bookie "$@" ;;
  node) cmd_node "$@" ;;
  gateway) cmd_gateway "$@" ;;
  wait-bookies) cmd_wait_bookies "$@" ;;
  wait-ready) cmd_wait_ready "$@" ;;
  sysctl) cmd_sysctl "$@" ;;
  logs) cmd_logs "$@" ;;
  clean) cmd_clean "$@" ;;
  *) sed -n '3,30p' "$0" >&2; exit 2 ;;
esac
