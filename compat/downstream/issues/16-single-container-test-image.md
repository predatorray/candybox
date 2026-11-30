[dist] Publish a single-container dev/test image (like `minio server`) for Testcontainers and CI

## Problem

Every downstream project in this investigation starts its S3 backend as **one** container or process. Examples: Testcontainers `GenericContainer` with MinIO (Paimon), SeaweedFS (Flink), or RustFS (Iceberg); a `minio` binary spawned by pytest (pyarrow); a single `docker run` in CI (object_store, OpenDAL). Candybox needs ZooKeeper, at least 3 bookies for the default 3/3/2 quorum, a node, and the gateway: 6 containers wired by compose. That's the main adoption barrier for "use Candybox as the S3 mock in my CI".

A working prototype is on branch `claude/s3-compat-gaps-analysis-1y5nrr` in `compat/downstream/allinone/`:
- `Dockerfile` is based on `apache/bookkeeper:4.17.1` and adds the Candybox distribution.
- `allinone-entrypoint.sh` runs `bookkeeper localbookie 3` (ZK on 2181 plus 3 in-process bookies), then `candybox-server`, then `candybox-s3-gateway` (S3 on 9711, health and `/readyz` on 9712). It writes a credentials file from `CANDYBOX_S3_ACCESS_KEY` / `CANDYBOX_S3_SECRET_KEY` (plus optional raw extra lines).
- `build.sh` builds the dist with Maven on the host, then the image.
- It's ready in about 45 s. All downstream migrations used it as a drop-in replacement for MinIO, SeaweedFS, and RustFS.

## Proposed work

1. Productize the image. Pick a base: either drop the BookKeeper image dependency and run ZK plus bookies from the Candybox distribution's own jars (`candybox-integration-tests` already starts in-JVM BookKeeper/ZK; a `candybox standalone` launcher could reuse that in one JVM), or keep `localbookie`. Run as non-root. Make data in-memory or tmpfs by default with an optional volume.
2. Add a `candybox standalone` (or `candybox-dev`) launcher in `candybox-dist/src/bin/` that starts everything in one process. That gives a single-process mode for non-Docker users too (pytest fixtures that spawn a binary).
3. Publish it as `zetaplusae/candybox:<ver>-standalone` (multi-arch, like the existing image workflow). Document the env vars: credentials, `CANDYBOX_S3_REGION` (and `*` once the region option (#240) exists), optional initial buckets (`CANDYBOX_S3_INITIAL_BUCKETS=a,b` is convenient for tests that expect a pre-created bucket, like SeaweedFS's `-bucket`), and heap.
4. Cut startup time: the target is <15 s to `/readyz`, since Testcontainers' default startup timeout is 60 s.
5. Optionally provide a Testcontainers module (`CandyboxContainer`) so Java users can write `new CandyboxContainer()` with `getS3URL()`, `getAccessKey()`, and `getSecretKey()`, like `MinIOContainer`.

## Acceptance

- `docker run -p 9711:9711 zetaplusae/candybox:<ver>-standalone` serves SigV4 S3 with documented credentials. The image has a HEALTHCHECK on `/readyz`.
- README and docs gain a "Use Candybox in your CI" section with Testcontainers, GitHub Actions `services:`, and docker-run examples.
- `compat/s3-tests` can optionally run against the standalone image too.
