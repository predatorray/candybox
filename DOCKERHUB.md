# Candybox

**A self-hosted, distributed, S3-like object store with a sorted LSM-tree index on Apache BookKeeper.**

Candybox keeps buckets and objects durable and replicated across a cluster. You reach it through an
S3-compatible HTTP gateway, a small TCP API, a Java client, or a command-line client. Listing, prefix
search and directory-walk workloads are sequential range scans over a sorted index, and durability is
delegated to [Apache BookKeeper](https://bookkeeper.apache.org/).

- Source, docs and issues: https://github.com/predatorray/candybox
- Documentation: https://predatorray.github.io/candybox/
- License: Apache 2.0

> **Vocabulary:** a **Box** is a bucket, a **Candy** is an object, a **CandyKey** is an object key,
> and a **Syrup** is a data ledger that holds object bytes.

## Quick reference

- **Images:** `zetaplusae/candybox` (storage node and CLI) and `zetaplusae/candybox:<tag>-standalone`
  (single-container dev/test)
- **Platforms:** `linux/amd64`, `linux/arm64`
- **Base:** Eclipse Temurin 17 JRE (Ubuntu 22.04), runs as unprivileged user `candybox` (uid 10001)
- **Helm chart:** `oci://registry-1.docker.io/zetaplusae/candybox-chart`
- **Maintained by:** [predatorray](https://github.com/predatorray)

## Tags

| Tag | Meaning |
|---|---|
| `latest` | Storage node image built from `main` |
| `X.Y.Z` | A tagged release |
| `sha-<commit>` | A specific commit |
| `latest-standalone`, `X.Y.Z-standalone`, `sha-<commit>-standalone` | The same, for the single-container dev/test image |

## How it works

- **Hash-partitioned Boxes.** Each Box has a fixed partition count, and each partition is an
  independent LSM tree with its own WAL, memtable, manifest and SSTables.
- **One fenced owner per partition.** A ZooKeeper lease plus a fencing token on every write keeps reads
  and writes consistent through failover. Partitions are spread evenly across nodes.
- **Everything lives in BookKeeper.** The WAL, SSTables, manifest and object data are all replicated,
  append-only ledgers.
- **Object bytes never enter the LSM tree.** The tree stores small pointers, so `copy` and `rename` are
  zero-copy, and `delete-range` is one tombstone instead of N deletes.

## Quick start: a local cluster

The repository's [`docker-compose.yml`](https://github.com/predatorray/candybox/blob/main/docker-compose.yml)
starts ZooKeeper, 3 BookKeeper bookies, 3 Candybox nodes, the S3 gateway (`:9711`) and the web
dashboard (`:9713/ui/`):

```bash
git clone https://github.com/predatorray/candybox && cd candybox
docker compose up -d
docker compose run --rm cli create-box photos
echo 'hello candybox' | docker compose run --rm -T cli put photos hello.txt
docker compose run --rm cli get photos hello.txt   # -> hello candybox
```

Tear down with `docker compose down` (add `-v` to wipe the data volumes).

## Quick start: one container for tests and CI

The `-standalone` image runs ZooKeeper, an in-process bookie, one node and the SigV4 S3 gateway in a
single JVM, like `minio server`.

> **Development and testing only.** Data is throwaway and is deleted when the container stops. Do not
> use it in production.

```bash
docker run -d -p 9711:9711 -e CANDYBOX_S3_INITIAL_BUCKETS=test-bucket \
  zetaplusae/candybox:latest-standalone
```

- Endpoint: `http://127.0.0.1:9711` (path-style addressing)
- Default credentials: access key `candybox`, secret `candyboxsecret`
- Any signing region is accepted
- The container's health check turns healthy once `:9712/readyz` returns 200

| Variable | Default | Meaning |
|---|---|---|
| `CANDYBOX_S3_ACCESS_KEY` / `CANDYBOX_S3_SECRET_KEY` | `candybox` / `candyboxsecret` | S3 credentials |
| `CANDYBOX_S3_INITIAL_BUCKETS` | none | Comma-separated buckets created before the container reports ready |
| `CANDYBOX_S3_REGION` | `us-east-1` | Region the gateway reports |
| `CANDYBOX_S3_AUTH_ENABLED` | `true` | Set `false` for an unauthenticated gateway |
| `CANDYBOX_HEAP_OPTS` | `-Xms128m -Xmx512m` | JVM heap |

GitHub Actions service container:

```yaml
services:
  s3:
    image: zetaplusae/candybox:latest-standalone
    ports: ["9711:9711"]
    env:
      CANDYBOX_S3_ACCESS_KEY: test
      CANDYBOX_S3_SECRET_KEY: test-secret
      CANDYBOX_S3_INITIAL_BUCKETS: test-bucket
```

Testcontainers (Java):

```java
GenericContainer<?> s3 = new GenericContainer<>("zetaplusae/candybox:latest-standalone")
        .withExposedPorts(9711)
        .withEnv("CANDYBOX_S3_INITIAL_BUCKETS", "test-bucket")
        .waitingFor(Wait.forHealthcheck());
```

## One image, several roles

The entrypoint picks the role from the first argument:

| Command | Role |
|---|---|
| `server [config-path]` (default) | Storage node |
| `s3-gateway [config-path]` | Stateless S3 HTTP gateway |
| `admin-api` | Stateless admin JSON API and web dashboard |
| `candybox <args>` | Command-line client |
| `standalone` | Dev/test whole cluster in one JVM (default of the `-standalone` image) |
| anything else | Run verbatim |

Run the CLI against a cluster by setting `CANDYBOX_SERVER` (or `-s host:port`):

```bash
docker run --rm -i --network candybox_default \
  -e CANDYBOX_SERVER=candybox-1:9709 -v "$PWD:/data" -w /data \
  zetaplusae/candybox candybox put photos cat.jpg cat.jpg --content-type image/jpeg
```

A few operations the sorted tree makes cheap:

```bash
candybox list   photos --start a --end m --reverse   # bounded, reverse-order range scan
candybox copy   photos cat.jpg cat-copy.jpg          # zero-copy
candybox rename photos cat.jpg pets/cat.jpg          # zero-copy move
candybox delete-range photos thumbnails/             # one range tombstone
```

## Ports

| Port | Image | Purpose |
|---|---|---|
| 9709 | node | Client TCP API |
| 9710 | node | `/healthz`, `/readyz`, `/metrics` |
| 9713 | node | Admin API and dashboard (`/ui/`) when running `admin-api` |
| 9711 | standalone | S3 API |
| 9712 | standalone | Gateway `/healthz`, `/readyz`, `/metrics` |

## Configuration

The node reads a properties file (the image ships `conf/candybox.properties.example`, used by default).
Any key can be overridden with an environment variable named `CANDYBOX_<KEY>`: upper-case it and turn
dots into underscores. The environment value wins.

| Key | Meaning | Default |
|---|---|---|
| `node.id` | Cluster-unique node id (falls back to the trailing number in `$HOSTNAME`) | none |
| `zookeeper.connect` | ZooKeeper connect string | `127.0.0.1:2181` |
| `server.bind` | Address clients connect to | `0.0.0.0:9709` |
| `server.advertised` | Address published to the cluster for routing | bind address |
| `health.port` | HTTP port for health and metrics | `9710` |

See [OPERATIONS.md](https://github.com/predatorray/candybox/blob/main/OPERATIONS.md) for every key,
TLS, SASL and S3 auth settings, and cluster operations.

The container handles `SIGTERM` for a graceful lease release, so stop it with `docker stop`.

## Kubernetes

Use the [Helm chart](https://github.com/predatorray/candybox/tree/main/candybox-charts), which supports
demo and production setups, optional BookKeeper and ZooKeeper, and external clusters:

```bash
helm install candybox oci://registry-1.docker.io/zetaplusae/candybox-chart --version <X.Y.Z>
```

## S3 compatibility

The gateway is a path-style S3 endpoint with optional SigV4 auth and ACLs. It is checked against the
[`ceph/s3-tests`](https://github.com/ceph/s3-tests) suite: with SigV4 auth and ACLs enabled, 224 of 838
boto3 functional tests pass (calibrated 2026-12-08). Range GET, multipart upload, conditional requests
and object tagging are implemented. Versioning, SSE, POST object, lifecycle, bucket policy, CORS, bucket
tagging and Object Lock are not yet. Unimplemented subresources return `501 NotImplemented`, and
requests that ask for SSE are rejected rather than stored unencrypted. See the
[per-family breakdown](https://github.com/predatorray/candybox/blob/main/compat/s3-tests/README.md#latest-calibration).

## Get help

- Documentation: https://predatorray.github.io/candybox/
- Bugs and questions: https://github.com/predatorray/candybox/issues
- Java client: `me.predatorray.candybox:candybox-client` on Maven Central
