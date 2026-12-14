#!/usr/bin/env bash
#
# DigitalOcean driver for the release benchmark (BENCHMARK_PLAN.md §3 and §7). The benchmark
# workflow calls it step by step; it can also be run by hand from a machine with doctl, jq and ssh.
#
#   cluster.sh preflight              check the sizes exist and are offered in the region
#   cluster.sh create                 SSH key, droplets, firewall; writes $BENCH_WORK/inventory.json
#   cluster.sh prepare IMAGE WARP     wait for first boot, copy the harness, Candybox image and warp
#   cluster.sh measure OUT            host records, fio on storage disks, iperf3 client -> storage
#   cluster.sh start                  start ZooKeeper, bookies, nodes and gateways; wait until ready
#   cluster.sh run PROFILE OUT        run profiles/PROFILE.conf on the client; fetch the results
#   cluster.sh collect OUT            fetch every host's service logs
#   cluster.sh teardown               delete this run's droplets, firewall, SSH keys and tag
#   cluster.sh sweep MAX_AGE_HOURS    delete benchmark resources of any run older than that
#
# IMAGE is either a gzip-compressed `docker save` of the Candybox node image tagged candybox:bench,
# which is copied to the storage hosts, or an image reference such as zetaplusae/candybox:0.1.2,
# which the storage hosts pull themselves. WARP is a linux/amd64 warp binary.
#
# Environment:
#   DIGITALOCEAN_ACCESS_TOKEN  read by doctl
#   BENCH_LABEL   names and tags this run's resources, e.g. candybox-bench-<run id> (not for sweep)
#   BENCH_WORK    private working directory for the SSH key, inventory and credentials
#   REGION, META_SIZE, STORAGE_SIZE, CLIENT_SIZE   placement and droplet sizes (create, preflight)
#   MIN_STORAGE_DISK_GB  preflight fails if a storage host has less disk than this [0]
#   TUNING        a tuning set name from benchmarks/tunings, applied by start [none: shipped defaults]
#   SSH_SOURCE    CIDR allowed to SSH in [the caller's public IPv4 address/32]
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
HARNESS=$(cd "${HERE}/.." && pwd)
# macOS tar would otherwise add AppleDouble (._*) files to the harness copied to the hosts.
export COPYFILE_DISABLE=1
# shellcheck source=../lib/common.sh
source "${HARNESS}/lib/common.sh"
# shellcheck source=../versions.env
source "${HARNESS}/versions.env"

BASE_TAG=candybox-bench
IMAGE_SLUG=ubuntu-24-04-x64
REMOTE=/opt/candybox-bench
STORAGE_COUNT=3

need_label() {
  [[ "${BENCH_LABEL:-}" =~ ^candybox-bench-[a-z0-9-]+$ ]] \
    || die "BENCH_LABEL must look like candybox-bench-<id>, got '${BENCH_LABEL:-}'"
}
need_work() {
  : "${BENCH_WORK:?set BENCH_WORK}"
  mkdir -p "${BENCH_WORK}"
  chmod 700 "${BENCH_WORK}"
}
inventory() { echo "${BENCH_WORK}/inventory.json"; }

# Hosts are named by role: meta, storage-1..3, client.
host_names() { jq -r '.[].host' "$(inventory)"; }
public_ip() { jq -r --arg h "$1" '.[] | select(.host == $h) | .public' "$(inventory)"; }
private_ip() { jq -r --arg h "$1" '.[] | select(.host == $h) | .private' "$(inventory)"; }

SSH_OPTS=()
ssh_init() {
  SSH_OPTS=(-i "${BENCH_WORK}/id_ed25519" -o BatchMode=yes -o ConnectTimeout=10
            -o StrictHostKeyChecking=accept-new -o "UserKnownHostsFile=${BENCH_WORK}/known_hosts"
            -o ServerAliveInterval=30 -o ServerAliveCountMax=10 -o LogLevel=ERROR)
}
# on HOST COMMAND: run a shell command on a host as root, with no input.
on() {
  local host=$1
  shift
  # shellcheck disable=SC2029  # the command is meant to expand here, then run there
  ssh -n "${SSH_OPTS[@]}" "root@$(public_ip "${host}")" "$@"
}
# send HOST COMMAND: like `on`, but the command reads this script's standard input.
send() {
  local host=$1
  shift
  # shellcheck disable=SC2029
  ssh "${SSH_OPTS[@]}" "root@$(public_ip "${host}")" "$@"
}
# svc HOST [VAR=value...] -- ARGS...: run host/services.sh on a host with the given environment.
svc() {
  local host=$1 cmd="env" arg
  shift
  while [[ $# -gt 0 && "$1" != -- ]]; do cmd+=" $(printf '%q' "$1")"; shift; done
  shift
  cmd+=" ${REMOTE}/benchmarks/host/services.sh"
  for arg in "$@"; do cmd+=" $(printf '%q' "${arg}")"; done
  on "${host}" "${cmd}"
}
# fetch HOST REMOTE_DIR LOCAL_DIR: copy a remote directory's contents here.
fetch() {
  mkdir -p "$3"
  on "$1" "tar -C $(printf '%q' "$2") -cz ." | tar -xz -C "$3"
}
# parallel COMMAND HOST...: run "COMMAND HOST" for every host at once; fail if any failed.
parallel() {
  local fn=$1 host pids=() failed=0 pid
  shift
  for host in "$@"; do "${fn}" "${host}" & pids+=($!); done
  for pid in "${pids[@]}"; do wait "${pid}" || failed=1; done
  return "${failed}"
}

storage_hosts() { local i; for ((i = 1; i <= STORAGE_COUNT; i++)); do echo "storage-${i}"; done; }

cmd_preflight() {
  : "${REGION:?}" "${META_SIZE:?}" "${STORAGE_SIZE:?}" "${CLIENT_SIZE:?}"
  local sizes size ok=1
  sizes=$(doctl compute size list --output json)
  for size in "${META_SIZE}" "${STORAGE_SIZE}" "${CLIENT_SIZE}"; do
    if jq -e --arg s "${size}" --arg r "${REGION}" \
         '.[] | select(.slug == $s and .available and (.regions | index($r)))' <<< "${sizes}" > /dev/null; then
      jq -r --arg s "${size}" '.[] | select(.slug == $s)
        | "size \(.slug): \(.vcpus) vCPU, \(.memory / 1024) GiB, \(.disk) GB disk, $\(.price_hourly)/h"' <<< "${sizes}" >&2
    elif jq -e --arg s "${size}" '.[] | select(.slug == $s)' <<< "${sizes}" > /dev/null; then
      log "size ${size} is not offered in region ${REGION}; it is in: $(jq -r --arg s "${size}" \
        '[.[] | select(.slug == $s) | .regions[]?] | join(" ")' <<< "${sizes}")"
      ok=0
    else
      # The size list holds only the sizes this account may create.
      log "size ${size} is not available to this DigitalOcean account (new accounts and teams often lack dedicated-CPU sizes until support raises their limits)"
      ok=0
    fi
  done
  # Deleted objects keep their disk space until Candybox's GC grace period and BookKeeper's
  # compaction pass, so a profile's writes add up; bookies turn read-only at 95% disk use.
  local disk=${MIN_STORAGE_DISK_GB:-0} have
  have=$(jq -r --arg s "${STORAGE_SIZE}" '[.[] | select(.slug == $s) | .disk][0] // empty' <<< "${sizes}")
  if [[ -n "${have}" ]] && (( have < disk )); then
    log "size ${STORAGE_SIZE} has ${have} GB of disk; this profile needs at least ${disk} GB per storage host"
    ok=0
  fi
  if [[ ${ok} -ne 1 ]]; then
    log "storage sizes this account can use in ${REGION} with at least ${disk} GB of disk, cheapest first:"
    jq -r --arg r "${REGION}" --argjson d "${disk}" '
      [ .[] | select(.available and (.regions // [] | index($r)) and .disk >= $d and (.gpu_info == null)) ]
      | sort_by(.price_hourly)[:8]
      | if length == 0 then "  (none: try another region)" else .[] | "  \(.slug): \(.vcpus) vCPU, \(.memory / 1024) GiB, \(.disk) GB disk, $\(.price_hourly)/h (\(.description))" end' \
      <<< "${sizes}" >&2
    die "preflight failed; set region and sizes from the lists above, or see: doctl compute size list"
  fi
  jq -r --arg m "${META_SIZE}" --arg s "${STORAGE_SIZE}" --arg c "${CLIENT_SIZE}" --argjson n "${STORAGE_COUNT}" '
    [ .[] | select(.slug == $m) | .price_hourly ] as [$pm]
    | [ .[] | select(.slug == $s) | .price_hourly ] as [$ps]
    | [ .[] | select(.slug == $c) | .price_hourly ] as [$pc]
    | "cluster list price: about $\(($pm + $n * $ps + $pc) * 100 | round / 100) per hour"' <<< "${sizes}" >&2
}

my_public_ip() {
  local url ip
  for url in https://api.ipify.org https://checkip.amazonaws.com; do
    ip=$(curl -fsS --max-time 10 "${url}" | tr -d '[:space:]') || continue
    [[ "${ip}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] && { echo "${ip}"; return; }
  done
  return 1
}

cmd_create() {
  need_label
  need_work
  : "${REGION:?}" "${META_SIZE:?}" "${STORAGE_SIZE:?}" "${CLIENT_SIZE:?}"
  local source=${SSH_SOURCE:-}
  if [[ -z "${source}" ]]; then
    source="$(my_public_ip)/32" || die "cannot determine this machine's public IP; set SSH_SOURCE"
  fi

  rm -f "${BENCH_WORK}/id_ed25519" "${BENCH_WORK}/id_ed25519.pub" "${BENCH_WORK}/known_hosts"
  ssh-keygen -q -t ed25519 -N '' -C "${BENCH_LABEL}" -f "${BENCH_WORK}/id_ed25519"
  local fingerprint
  # The trailing epoch lets the sweeper age keys, which have no creation time of their own.
  fingerprint=$(doctl compute ssh-key import "${BENCH_LABEL}-$(date +%s)" \
    --public-key-file "${BENCH_WORK}/id_ed25519.pub" --output json \
    | jq -r 'if type == "array" then .[0].fingerprint else .fingerprint end')
  log "imported SSH key ${fingerprint}"

  doctl compute tag create "${BASE_TAG}" > /dev/null 2>&1 || true
  doctl compute tag create "${BENCH_LABEL}" > /dev/null 2>&1 || true
  # Create the firewall first, so no droplet is ever reachable without it.
  doctl compute firewall create --name "${BENCH_LABEL}" --tag-names "${BENCH_LABEL}" \
    --inbound-rules "protocol:tcp,ports:22,address:${source} protocol:tcp,ports:all,tag:${BENCH_LABEL} protocol:udp,ports:all,tag:${BENCH_LABEL} protocol:icmp,tag:${BENCH_LABEL}" \
    --outbound-rules "protocol:tcp,ports:all,address:0.0.0.0/0,address:::/0 protocol:udp,ports:all,address:0.0.0.0/0,address:::/0 protocol:icmp,address:0.0.0.0/0,address:::/0" \
    > /dev/null
  log "firewall ${BENCH_LABEL}: SSH from ${source} only"

  local common=(--region "${REGION}" --image "${IMAGE_SLUG}" --ssh-keys "${fingerprint}"
                --tag-names "${BASE_TAG},${BENCH_LABEL}" --user-data-file "${HERE}/cloud-init.yaml"
                --wait --output json)
  local names=() host
  for host in $(storage_hosts); do names+=("${BENCH_LABEL}-${host}"); done
  log "creating droplets in ${REGION}: meta ${META_SIZE}, ${STORAGE_COUNT} x storage ${STORAGE_SIZE}, client ${CLIENT_SIZE}"
  local pids=() pid failed=0 role
  # With --output json, doctl reports an API error as JSON on stdout, so keep stdout to show it.
  doctl compute droplet create "${BENCH_LABEL}-meta" --size "${META_SIZE}" "${common[@]}" \
    > "${BENCH_WORK}/create-meta.json" &
  pids+=($!)
  doctl compute droplet create "${names[@]}" --size "${STORAGE_SIZE}" "${common[@]}" \
    > "${BENCH_WORK}/create-storage.json" &
  pids+=($!)
  doctl compute droplet create "${BENCH_LABEL}-client" --size "${CLIENT_SIZE}" "${common[@]}" \
    > "${BENCH_WORK}/create-client.json" &
  pids+=($!)
  for pid in "${pids[@]}"; do wait "${pid}" || failed=1; done
  if [[ ${failed} -ne 0 ]]; then
    local reason
    for role in meta storage client; do
      # Best effort: a create that succeeded, or died before printing, has no error to show.
      reason=$(jq -r '.errors[]?.detail' "${BENCH_WORK}/create-${role}.json" 2> /dev/null) || reason=""
      [[ -z "${reason}" ]] || log "${role}: ${reason}"
    done
    die "creating the droplets failed (teardown deletes any that were created)"
  fi

  doctl compute droplet list --tag-name "${BENCH_LABEL}" --output json | jq --arg p "${BENCH_LABEL}-" '
    [ .[] | {
        host: (.name | ltrimstr($p)),
        id: .id,
        size: .size_slug,
        public: ([.networks.v4[] | select(.type == "public") | .ip_address][0]),
        private: ([.networks.v4[] | select(.type == "private") | .ip_address][0])
      } ] | sort_by(.host)' > "$(inventory)"
  local count
  count=$(jq length "$(inventory)")
  [[ ${count} -eq $((STORAGE_COUNT + 2)) ]] || die "expected $((STORAGE_COUNT + 2)) droplets, found ${count}"
  jq -r '.[] | "\(.host): \(.size) public \(.public) private \(.private)"' "$(inventory)" >&2
}

# load_candybox_image HOST: make the image under test available on HOST as candybox:bench.
load_candybox_image() {
  if [[ -f "${PREPARE_IMAGE}" ]]; then
    send "$1" 'gzip -dc | docker load -q > /dev/null' < "${PREPARE_IMAGE}"
  else
    on "$1" "docker pull -q --platform linux/amd64 ${PREPARE_IMAGE} > /dev/null &&
      docker tag ${PREPARE_IMAGE} candybox:bench"
  fi
}

prepare_host() {
  local host=$1 status
  wait_for "SSH on ${host}" 300 on "${host}" true || return 1
  status=0
  on "${host}" 'cloud-init status --wait > /dev/null' || status=$?
  # 2 means "done with recoverable errors"; accept it if Docker is there.
  if [[ ${status} -ne 0 ]] && ! on "${host}" 'docker info > /dev/null 2>&1'; then
    log "first boot failed on ${host}:"
    on "${host}" 'cloud-init status --long; tail -20 /var/log/cloud-init-output.log' >&2 || true
    return 1
  fi
  # macOS tar records extended attributes as pax headers that the hosts' GNU tar warns about per file.
  tar -C "${HARNESS}/.." -cz "$(basename "${HARNESS}")" \
    | send "${host}" "tar -xz --warning=no-unknown-keyword -C ${REMOTE}"
  case "${host}" in
    meta)
      on "${host}" "docker pull -q ${ZOOKEEPER_IMAGE} > /dev/null && docker pull -q ${BOOKKEEPER_IMAGE} > /dev/null" ;;
    storage-*)
      load_candybox_image "${host}"
      on "${host}" "docker pull -q ${BOOKKEEPER_IMAGE} > /dev/null" ;;
    client)
      send "${host}" "cat > ${REMOTE}/warp && chmod +x ${REMOTE}/warp" < "${PREPARE_WARP}"
      # The ops tests (copy, rename, prefix delete) run the node image's client jars in a JDK.
      on "${host}" "docker pull -q ${JDK_IMAGE} > /dev/null"
      load_candybox_image "${host}" ;;
  esac
  log "${host} prepared"
}

cmd_prepare() {
  need_work
  ssh_init
  PREPARE_IMAGE=${1:?image archive} PREPARE_WARP=${2:?warp binary}
  [[ -f "${PREPARE_IMAGE}" || "${PREPARE_IMAGE}" =~ ^[a-z0-9][a-z0-9./_-]*(:[A-Za-z0-9._-]+)?(@sha256:[0-9a-f]{64})?$ ]] \
    || die "IMAGE must be an image archive or an image reference, got '${PREPARE_IMAGE}'"
  [[ -x "${PREPARE_WARP}" ]] || die "no executable warp binary at ${PREPARE_WARP}"
  # shellcheck disable=SC2046
  parallel prepare_host $(host_names) || die "preparing the hosts failed"
}

measure_host() {
  local host=$1 fio_dir=""
  [[ "${host}" == storage-* ]] && fio_dir=/var/lib/candybox-bench/fio
  on "${host}" "${REMOTE}/benchmarks/host/sysinfo.sh ${REMOTE}/env ${fio_dir}"
}

cmd_measure() {
  need_work
  ssh_init
  local out=${1:?output dir} host results="{}" result
  # shellcheck disable=SC2046
  parallel measure_host $(host_names) || die "recording host information failed"
  for host in $(storage_hosts); do
    on "${host}" 'iperf3 -s -D -1' || die "iperf3 server on ${host} failed"
    sleep 1
    result=$(on client "iperf3 -c $(private_ip "${host}") -t 10 -P 4 -J") || die "iperf3 to ${host} failed"
    results=$(jq --arg h "${host}" --argjson r "${result}" '. + {($h): $r}' <<< "${results}")
  done
  send client "cat > ${REMOTE}/env/iperf3.json" <<< "${results}"
  for host in $(host_names); do fetch "${host}" "${REMOTE}/env" "${out}/env/${host}"; done
  log "host records in ${out}/env"
}

# heap_env HOST: JVM sizes for a storage host from its memory. 7/16 of it goes to the three JVMs
# (bookie heap 1/16 and direct memory 1/8, node heap 1/8, gateway heap 1/8); the rest is page cache.
# The gateway buffers request bodies in direct memory (which defaults to its heap size), so it needs
# room for 32 concurrent 64 MiB uploads.
heap_env() {
  local mib
  mib=$(on "$1" "free -m | awk '/^Mem:/ { print \$2 }'")
  echo "BOOKIE_HEAP=$((mib / 16))m BOOKIE_DIRECT=$((mib / 8))m" \
       "NODE_HEAP_OPTS=-Xms$((mib / 8))m@-Xmx$((mib / 8))m" \
       "GATEWAY_HEAP_OPTS=-Xms$((mib / 8))m@-Xmx$((mib / 8))m"
}

cmd_start() {
  need_work
  ssh_init
  local zk host i heaps=() kv
  zk="$(private_ip meta):2181"

  # Every storage host has the same size; take the JVM sizes from the first.
  for kv in $(heap_env storage-1); do heaps+=("${kv//@/ }"); done
  log "JVM sizes: ${heaps[*]}"
  if [[ -n "${TUNING:-}" ]]; then
    [[ "${TUNING}" =~ ^[a-z0-9-]+$ && -f "${HARNESS}/tunings/${TUNING}.conf" ]] \
      || die "no tuning named '${TUNING}'"
    heaps+=("TUNING_FILE=${REMOTE}/benchmarks/tunings/${TUNING}.conf")
    for host in $(host_names); do
      svc "${host}" "TUNING_FILE=${REMOTE}/benchmarks/tunings/${TUNING}.conf" -- sysctl "${host%%-*}"
    done
    log "tuning ${TUNING} applied"
  fi

  # Kernel settings first: they apply only to sockets opened after them.
  svc meta "ZK_CONNECT=${zk}" -- zookeeper
  svc meta "ZK_CONNECT=${zk}" -- bk-init

  i=0
  for host in $(storage_hosts); do
    i=$((i + 1))
    svc "${host}" "ZK_CONNECT=${zk}" "${heaps[@]}" -- bookie "${i}" "$(private_ip "${host}")"
  done
  svc meta "ZK_CONNECT=${zk}" -- wait-bookies "${STORAGE_COUNT}"

  i=0
  for host in $(storage_hosts); do
    i=$((i + 1))
    svc "${host}" "ZK_CONNECT=${zk}" "${heaps[@]}" -- node "${i}" "$(private_ip "${host}")"
  done
  for host in $(storage_hosts); do svc "${host}" -- wait-ready http://127.0.0.1:9710/readyz; done

  local key=bench secret
  secret=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  ( umask 077
    printf 's3.key.%s.secret = %s\ns3.key.%s.principal = User:bench\n' "${key}" "${secret}" "${key}" \
      > "${BENCH_WORK}/credentials.properties"
    printf 'WARP_ACCESS_KEY=%s\nWARP_SECRET_KEY=%s\n' "${key}" "${secret}" > "${BENCH_WORK}/creds.env" )
  send client "umask 077 && cat > ${REMOTE}/creds.env" < "${BENCH_WORK}/creds.env"

  # The gateway container runs as the image's candybox user (uid 10001, see the Dockerfile), so it
  # owns the mounted credentials file; root's 0600 file would be unreadable to it.
  i=0
  for host in $(storage_hosts); do
    i=$((i + 1))
    send "${host}" "umask 077 && cat > ${REMOTE}/credentials.properties && chown 10001:10001 ${REMOTE}/credentials.properties" \
      < "${BENCH_WORK}/credentials.properties"
    svc "${host}" "ZK_CONNECT=${zk}" "${heaps[@]}" -- gateway "${i}" "${REMOTE}/credentials.properties"
  done
  for host in $(storage_hosts); do svc "${host}" -- wait-ready http://127.0.0.1:9712/readyz; done
  log "cluster ready"
}

cmd_run() {
  need_work
  ssh_init
  local profile=${1:?profile name} out=${2:?output dir} hosts="" host status=0
  [[ "${profile}" =~ ^[a-z0-9-]+$ && -f "${HARNESS}/profiles/${profile}.conf" ]] \
    || die "no profile named '${profile}'"
  for host in $(storage_hosts); do hosts+="${hosts:+,}$(private_ip "${host}"):9711"; done
  on client "cd ${REMOTE} && rm -rf results && set -a && . ./creds.env && set +a &&
    benchmarks/run-profile.sh --warp ./warp --hosts ${hosts} \
      --zk $(private_ip meta):2181 --candybox-image candybox:bench \
      --profile benchmarks/profiles/${profile}.conf --out ${REMOTE}/results" || status=$?
  fetch client "${REMOTE}/results" "${out}" || log "could not fetch results from the client"
  return "${status}"
}

collect_host() {
  local host=$1
  svc "${host}" -- logs "${REMOTE}/logs" || true
  on "${host}" "journalctl -k --no-pager > ${REMOTE}/logs/kernel.log 2>&1 || true;
    df -h > ${REMOTE}/logs/df.txt 2>&1 || true; free -m > ${REMOTE}/logs/free.txt 2>&1 || true"
  fetch "${host}" "${REMOTE}/logs" "${COLLECT_OUT}/logs/${host}"
}

cmd_collect() {
  need_work
  ssh_init
  COLLECT_OUT=${1:?output dir}
  [[ -f "$(inventory)" ]] || { log "no inventory; nothing to collect"; return 0; }
  # shellcheck disable=SC2046
  parallel collect_host $(host_names) || log "some logs could not be collected"
}

cmd_teardown() {
  need_label
  local ids
  doctl compute droplet delete --tag-name "${BENCH_LABEL}" --force > /dev/null 2>&1 || true
  ids=$(doctl compute firewall list --output json | jq -r --arg n "${BENCH_LABEL}" '.[] | select(.name == $n) | .id')
  for id in ${ids}; do doctl compute firewall delete "${id}" --force; done
  ids=$(doctl compute ssh-key list --output json | jq -r --arg n "${BENCH_LABEL}-" '.[] | select(.name | startswith($n)) | .id')
  for id in ${ids}; do doctl compute ssh-key delete "${id}" --force; done
  # Droplet deletion is asynchronous; wait until none is left so the tag can go too.
  wait_for "droplets of ${BENCH_LABEL} to be deleted" 300 bash -c \
    "[ \"\$(doctl compute droplet list --tag-name '${BENCH_LABEL}' --format ID --no-header | wc -l)\" -eq 0 ]" \
    || die "droplets tagged ${BENCH_LABEL} are still present"
  doctl compute tag delete "${BENCH_LABEL}" --force > /dev/null 2>&1 || true
  log "teardown of ${BENCH_LABEL} complete"
}

cmd_sweep() {
  local hours=${1:?max age in hours} cutoff name id created
  cutoff=$(( $(date +%s) - hours * 3600 ))
  while read -r id name created; do
    [[ -n "${id}" ]] || continue
    if (( $(date -d "${created}" +%s) < cutoff )); then
      log "deleting droplet ${name} (created ${created})"
      doctl compute droplet delete "${id}" --force
    fi
  done < <(doctl compute droplet list --tag-name "${BASE_TAG}" --output json \
             | jq -r '.[] | "\(.id) \(.name) \(.created_at)"')
  while read -r id name created; do
    [[ -n "${id}" ]] || continue
    if (( $(date -d "${created}" +%s) < cutoff )); then
      log "deleting firewall ${name} (created ${created})"
      doctl compute firewall delete "${id}" --force
    fi
  done < <(doctl compute firewall list --output json \
             | jq -r '.[] | select(.name | startswith("candybox-bench-")) | "\(.id) \(.name) \(.created_at)"')
  while read -r id name; do
    [[ -n "${id}" ]] || continue
    if [[ "${name}" =~ -([0-9]{10})$ ]] && (( BASH_REMATCH[1] < cutoff )); then
      log "deleting SSH key ${name}"
      doctl compute ssh-key delete "${id}" --force
    fi
  done < <(doctl compute ssh-key list --output json \
             | jq -r '.[] | select(.name | startswith("candybox-bench-")) | "\(.id) \(.name)"')
  while read -r name; do
    [[ -n "${name}" ]] || continue
    log "deleting empty tag ${name}"
    doctl compute tag delete "${name}" --force || true
  done < <(doctl compute tag list --output json \
             | jq -r '.[] | select((.name | startswith("candybox-bench-")) and .resources.count == 0) | .name')
  log "sweep complete"
}

command=${1:-}
shift || true
case "${command}" in
  preflight) cmd_preflight "$@" ;;
  create) cmd_create "$@" ;;
  prepare) cmd_prepare "$@" ;;
  measure) cmd_measure "$@" ;;
  start) cmd_start "$@" ;;
  run) cmd_run "$@" ;;
  collect) cmd_collect "$@" ;;
  teardown) cmd_teardown "$@" ;;
  sweep) cmd_sweep "$@" ;;
  *) sed -n '3,30p' "$0" >&2; exit 2 ;;
esac
