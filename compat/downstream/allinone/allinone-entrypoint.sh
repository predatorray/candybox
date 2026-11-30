#!/usr/bin/env bash
# ZK (2181) + 3 local bookies, then node (9709) and S3 gateway (9711, health 9712) in one container.
set -euo pipefail
cd /opt/bookkeeper
bin/bookkeeper localbookie 3 > /opt/candybox/logs/localbookie.log 2>&1 &
for _ in $(seq 1 120); do (exec 3<>/dev/tcp/127.0.0.1/2181) 2>/dev/null && break; sleep 0.5; done
sleep 3
creds=/opt/candybox/conf/gateway-credentials.properties
{
  echo "s3.key.${CANDYBOX_S3_ACCESS_KEY}.secret = ${CANDYBOX_S3_SECRET_KEY}"
  echo "s3.key.${CANDYBOX_S3_ACCESS_KEY}.principal = User:${CANDYBOX_S3_ACCESS_KEY}"
  [[ -n "${CANDYBOX_S3_EXTRA_CREDENTIALS:-}" ]] && printf '%b\n' "$CANDYBOX_S3_EXTRA_CREDENTIALS"
} > "$creds"
cd /opt/candybox
CANDYBOX_NODE_ID=1 CANDYBOX_ZOOKEEPER_CONNECT=127.0.0.1:2181 CANDYBOX_ADVERTISED=127.0.0.1:9709 \
  CANDYBOX_HEAP_OPTS="${CANDYBOX_NODE_HEAP:--Xms256m -Xmx768m}" \
  candybox-server conf/candybox.properties.example > logs/node.out 2>&1 &
for _ in $(seq 1 240); do (exec 3<>/dev/tcp/127.0.0.1/9709) 2>/dev/null && break; sleep 0.5; done
export CANDYBOX_ZOOKEEPER_CONNECT=127.0.0.1:2181 CANDYBOX_S3_BIND=0.0.0.0:9711 CANDYBOX_HEALTH_PORT=9712 \
  CANDYBOX_S3_AUTH_ENABLED="${CANDYBOX_S3_AUTH_ENABLED:-true}" CANDYBOX_AUTH_CREDENTIALS_FILE="$creds" \
  CANDYBOX_HEAP_OPTS="${CANDYBOX_GATEWAY_HEAP:--Xms256m -Xmx768m}"
exec candybox-s3-gateway conf/candybox-s3-gateway.properties.example
