#!/usr/bin/env bash
#
# Records what a host is made of, so results can be explained by hardware differences.
#
#   sysinfo.sh OUT_DIR [FIO_DIR]
#
# Writes OUT_DIR/sysinfo.txt (CPU, memory, kernel, disks). With FIO_DIR, also runs a 30-second fio
# test of 4 KiB sequential writes with an fsync after each one in that directory (roughly a
# BookKeeper journal) and writes OUT_DIR/fio.json. FIO_SECONDS changes the duration.
set -euo pipefail

out=${1:?output dir}
fio_dir=${2:-}
mkdir -p "${out}"
{
  echo "## hostname"; hostname
  echo "## uname"; uname -a
  echo "## lscpu"; lscpu
  echo "## memory"; free -b
  echo "## disks"; lsblk -o NAME,SIZE,TYPE,ROTA,MODEL,MOUNTPOINT 2>/dev/null || true
  echo "## filesystems"; df -h -x tmpfs -x devtmpfs -x overlay 2>/dev/null || true
  echo "## docker"; docker version --format '{{.Server.Version}}' 2>/dev/null || true
} > "${out}/sysinfo.txt" 2>&1

if [[ -n "${fio_dir}" ]]; then
  if command -v fio > /dev/null; then
    mkdir -p "${fio_dir}"
    fio --name=journal --directory="${fio_dir}" --rw=write --bs=4k --size=256m --fsync=1 \
      --ioengine=sync --time_based --runtime="${FIO_SECONDS:-30}" --output-format=json \
      > "${out}/fio.json"
    rm -f "${fio_dir}"/journal.*
  else
    echo "fio not installed; skipped" > "${out}/fio.skipped"
  fi
fi
