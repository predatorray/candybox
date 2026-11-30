# Single-container Candybox for downstream test suites (Testcontainers drop-in, like `minio server`).
# Runs ZooKeeper + 3 bookies (BookKeeper `localbookie`), one Candybox node and the S3 gateway.
# Build context: a directory holding the unpacked distribution as ./candybox plus this folder's files.
#   docker build -t candybox-allinone:ci <context>
ARG BK_IMAGE=apache/bookkeeper:4.17.1
FROM ${BK_IMAGE}
COPY candybox /opt/candybox
COPY allinone-entrypoint.sh /usr/local/bin/allinone-entrypoint.sh
RUN chmod 0755 /usr/local/bin/allinone-entrypoint.sh && mkdir -p /opt/candybox/data /opt/candybox/logs
ENV CANDYBOX_HOME=/opt/candybox CANDYBOX_CONF_DIR=/opt/candybox/conf CANDYBOX_LOG_DIR=/opt/candybox/logs \
    PATH=/opt/candybox/bin:${PATH} \
    CANDYBOX_S3_ACCESS_KEY=candybox CANDYBOX_S3_SECRET_KEY=candyboxsecret
EXPOSE 9711 9712
HEALTHCHECK --interval=5s --timeout=5s --start-period=60s --retries=24 CMD wget -q -O /dev/null http://127.0.0.1:9712/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/allinone-entrypoint.sh"]
