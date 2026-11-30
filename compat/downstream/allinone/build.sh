#!/usr/bin/env bash
# Build the single-container Candybox test image (ZK + 3 bookies + node + SigV4 S3 gateway).
#   compat/downstream/allinone/build.sh [image-tag]        (default tag: candybox-allinone:ci)
# Run from anywhere inside a Candybox checkout. Builds the distribution on the host with Maven
# (so host proxy/settings apply), then packages it on top of the apache/bookkeeper image.
# Container: S3 on 9711, health on 9712 (/readyz returns 200 once the gateway can serve).
# Credentials: CANDYBOX_S3_ACCESS_KEY / CANDYBOX_S3_SECRET_KEY (default candybox / candyboxsecret);
# CANDYBOX_S3_EXTRA_CREDENTIALS may add raw `s3.key.*` lines (use \n between lines).
set -euo pipefail
tag="${1:-candybox-allinone:ci}"
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
if [[ "${SKIP_MVN:-0}" != 1 ]]; then
  (cd "$root" && mvn -q -B -DskipTests -Dcandybox.charts.skip=true package)
fi
ctx="$(mktemp -d)"; trap 'rm -rf "$ctx"' EXIT
mkdir -p "$ctx/candybox"
tar -xzf "$root"/candybox-dist/target/candybox-*.tar.gz -C "$ctx/candybox" --strip-components=1
cp "$here/Dockerfile" "$here/allinone-entrypoint.sh" "$ctx/"
docker build -q -t "$tag" "$ctx"
echo "built $tag"
