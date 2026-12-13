# syntax=docker/dockerfile:1
#
# Multi-stage build for a Candybox storage node, built straight from the git source.
#
# Lives at the repo root so Docker Hub's automated build (which clones the repo and runs
# `docker build .` from the root) needs no extra configuration. To build locally:
#
#   docker build -t candybox:latest .
#
# Stage 1 compiles the project with Maven and assembles the runtime distribution
# (bin/ lib/ conf/ logs/); stage 2 ships just that distribution on a JRE.

# ---------------------------------------------------------------------------
# Stage 1: build the distribution from source.
# ---------------------------------------------------------------------------
FROM maven:3.9-eclipse-temurin-17 AS build

# The local Maven repository lives in an image layer, not only in a BuildKit cache mount. CI
# restores image layers from the GitHub Actions cache, but never cache-mount contents: with the
# repository only in the mount, a CI run that hit the cached dependency layer still downloaded
# every artifact again in the package step, and Maven Central's rate limit (HTTP 429) failed the
# build. Retry 429/503 longer than the resolver's default (3 tries, 5 s apart), honouring any
# Retry-After, for the downloads that still happen. MAVEN_ARGS applies to every mvn call below.
ENV MAVEN_REPO=/opt/m2/repository
ENV MAVEN_ARGS="-Dmaven.repo.local=${MAVEN_REPO} \
    -Daether.connector.http.retryHandler.count=8 \
    -Daether.connector.http.retryHandler.interval=10000"

WORKDIR /src

# Resolve dependencies first against just the POMs so this layer is cached and only
# re-runs when a pom.xml changes, not on every source edit. The cache mount keeps local
# rebuilds after a POM change incremental; the copy puts the result in the layer, where the
# package step (and a CI cache hit) find it.
COPY pom.xml ./
COPY candybox-common/pom.xml            candybox-common/
COPY candybox-bookkeeper/pom.xml        candybox-bookkeeper/
COPY candybox-coordination/pom.xml      candybox-coordination/
COPY candybox-lsm/pom.xml               candybox-lsm/
COPY candybox-protocol/pom.xml          candybox-protocol/
COPY candybox-server/pom.xml            candybox-server/
COPY candybox-client/pom.xml            candybox-client/
COPY candybox-s3-gateway/pom.xml        candybox-s3-gateway/
COPY candybox-admin-api/pom.xml         candybox-admin-api/
COPY candybox-web/pom.xml               candybox-web/
COPY candybox-standalone/pom.xml        candybox-standalone/
COPY candybox-integration-tests/pom.xml candybox-integration-tests/
COPY candybox-dist/pom.xml              candybox-dist/
COPY candybox-charts/pom.xml            candybox-charts/
RUN --mount=type=cache,target=/root/.m2 \
    mvn -q -B -DskipTests -Dmaven.repo.local=/root/.m2/repository dependency:go-offline \
 && mkdir -p "$(dirname "$MAVEN_REPO")" \
 && cp -a /root/.m2/repository "$MAVEN_REPO"

# Now the sources. Build and assemble the distribution tarball (tests run via `mvn verify`
# in CI, not here, so the image build stays fast and dependency-free).
#
# `-Pfrontend` activates the candybox-web frontend-maven-plugin executions: download node, run
# `npm ci` + `vite build`, and emit the SPA into the web jar at /ui/. The admin API picks the
# bundle up off the classpath at runtime. Without this profile the image still works but /ui/
# serves the "UI bundle not built" placeholder.
COPY . .
RUN mvn -q -B -DskipTests -Dcandybox.charts.skip=true -Pfrontend package

# Unpack the assembled distribution to a stable, version-independent path so the runtime
# stage does not need to know the project version.
RUN mkdir -p /opt/candybox \
 && tar -xzf candybox-dist/target/candybox-*.tar.gz -C /opt/candybox --strip-components=1

# ---------------------------------------------------------------------------
# Stage 2: common runtime base.
# ---------------------------------------------------------------------------
# Temurin 17 JRE on pinned Ubuntu 22.04: glibc (BookKeeper's RocksDB JNI and Netty native
# transports are glibc-built), includes bash for the launch scripts, and OS-pinned for
# reproducible rebuilds.
FROM eclipse-temurin:17-jre-jammy AS runtime

# Unprivileged runtime user.
RUN useradd --system --uid 10001 --create-home --home-dir /opt/candybox candybox

COPY --from=build --chown=candybox:candybox /opt/candybox /opt/candybox

RUN mkdir -p /opt/candybox/data /opt/candybox/logs \
 && chown candybox:candybox /opt/candybox/data /opt/candybox/logs

# Dual-purpose entrypoint: the same image runs the storage node or the `candybox` client CLI.
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh

ENV CANDYBOX_HOME=/opt/candybox \
    CANDYBOX_CONF_DIR=/opt/candybox/conf \
    CANDYBOX_LOG_DIR=/opt/candybox/logs \
    PATH=/opt/candybox/bin:${PATH}

USER candybox
WORKDIR /opt/candybox

# ---------------------------------------------------------------------------
# Target `standalone`: the single-container DEV/TEST image (published as `<tag>-standalone`).
# ---------------------------------------------------------------------------
# ZooKeeper, in-process bookies, one node and the SigV4 S3 gateway in one JVM, like
# `minio server`. NOT FOR PRODUCTION: data is throwaway (not fsynced, deleted on stop; mount a
# tmpfs at /opt/candybox/data to keep it in memory). Build with
# `docker build --target standalone -t candybox:standalone .`; see OPERATIONS.md.
FROM runtime AS standalone

# S3 listens on all container interfaces (the binary defaults to loopback); only 9711/9712 are
# exposed, so the embedded ZooKeeper and bookies stay inside the container.
ENV CANDYBOX_STANDALONE_DATA_DIR=/opt/candybox/data \
    CANDYBOX_S3_BIND=0.0.0.0:9711 \
    CANDYBOX_HEAP_OPTS="-Xms128m -Xmx512m"

# S3 API and the gateway's health/readiness/metrics.
EXPOSE 9711 9712

# /readyz answers 200 once the gateway can route to the node (initial buckets already exist).
# Plain bash so the check needs no curl/wget in the image.
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --start-interval=1s --retries=3 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/9712 && printf 'GET /readyz HTTP/1.0\\r\\n\\r\\n' >&3 && head -n 1 <&3 | grep -q ' 200'"]

ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["standalone"]

# ---------------------------------------------------------------------------
# Default target: the storage node image (keep it LAST so `docker build .` builds it).
# ---------------------------------------------------------------------------
FROM runtime AS node

# Client (TCP), per-node health/metrics (HTTP), and the admin/dashboard API (HTTP).
EXPOSE 9709 9710 9713

# Default to the storage node (foreground; Docker/Kubernetes delivers SIGTERM for graceful lease
# release). Pass `candybox <args…>` to use the same image as the client CLI instead.
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["server"]
