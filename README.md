<div align="center">
    <img src="https://raw.githubusercontent.com/predatorray/candybox/assets/logo.svg" alt="Candybox" height="120" />
    <h1>Candybox</h1>
    <h3><em>A self-hosted, distributed object store with a sorted LSM-tree index on Apache BookKeeper</em></h3>
</div>

<p align="center">
    <i>Listing, Prefix Search, and Directory-walk workloads are sequential range scans,<br>with durability delegated to BookKeeper.</i>
</p>

<p align="center">
  <a href="https://www.producthunt.com/products/candybox?embed=true&amp;utm_source=badge-featured&amp;utm_medium=badge&amp;utm_campaign=badge-candybox" target="_blank" rel="noopener noreferrer"><img alt="Candybox - Object Storage, Sorted By Design. | Product Hunt" width="250" height="54" src="https://api.producthunt.com/widgets/embed-image/v1/featured.svg?post_id=1358562&amp;theme=light&amp;t=1797140554975"></a>
</p>

<p align="center">
  <a href="https://predatorray.github.io/candybox/"><img alt="Documentation" src="https://img.shields.io/badge/docs-website-blue"></a>
  <a href="https://javadoc.io/doc/me.predatorray.candybox/candybox-client"><img alt="Javadoc" src="https://javadoc.io/badge2/me.predatorray.candybox/candybox-client/javadoc.svg"></a>
  <a href="https://central.sonatype.com/artifact/me.predatorray.candybox/candybox-client"><img alt="Maven Central Version" src="https://img.shields.io/maven-central/v/me.predatorray.candybox/candybox-client"></a>
  <a href="https://hub.docker.com/r/zetaplusae/candybox"><img alt="Docker Hub" src="https://img.shields.io/badge/dockerhub-available-2496ED?logo=docker&logoColor=white"></a>
  <a href="https://github.com/predatorray/candybox/releases"><img alt="GitHub Release" src="https://img.shields.io/github/v/release/predatorray/candybox"></a>
  <a href="https://github.com/predatorray/candybox/blob/main/LICENSE"><img alt="License" src="https://img.shields.io/github/license/predatorray/candybox"></a>
  <br>
  <a href="https://github.com/predatorray/candybox/actions/workflows/ci.yml"><img alt="Build" src="https://img.shields.io/github/actions/workflow/status/predatorray/candybox/ci.yml?branch=main"></a>
  <a href="https://github.com/predatorray/candybox/actions/workflows/docker-publish.yml"><img alt="Docker" src="https://img.shields.io/github/actions/workflow/status/predatorray/candybox/docker-publish.yml?branch=main&label=deploy"></a>
  <a href="https://codecov.io/github/predatorray/candybox" ><img src="https://codecov.io/github/predatorray/candybox/graph/badge.svg?token=L1FZZY3569"/></a>
  <a href="compat/s3-tests/README.md"><img alt="S3 compatibility" src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/predatorray/candybox/main/compat/s3-tests/badge.json"></a>
  <br>
  <a href="https://deepwiki.com/predatorray/candybox"><img alt="Ask DeepWiki" src="https://img.shields.io/badge/Ask-DeepWiki-1E6BB8"></a>
  <a href="https://claude.ai/new?q=Read%20https%3A%2F%2Fpredatorray.github.io%2Fcandybox%2Fllms.txt%20and%20the%20Candybox%20documentation%20pages%20it%20links%20to%20%28start%20with%20Concepts%20%26%20architecture%29.%20Then%20explain%20how%20Candybox%20works%3A%20where%20object%20bytes%20and%20the%20LSM%20index%20are%20stored%20in%20Apache%20BookKeeper%2C%20how%20partitions%20and%20fenced%20ownership%20keep%20writes%20consistent%2C%20what%20it%20does%20well%2C%20and%20its%20current%20limitations.%20Cite%20the%20pages%20you%20used."><img alt="Ask Claude" src="https://img.shields.io/badge/Ask-Claude-D97757?logo=claude&logoColor=white"></a>
  <a href="https://chatgpt.com/?q=Read%20https%3A%2F%2Fpredatorray.github.io%2Fcandybox%2Fllms.txt%20and%20the%20Candybox%20documentation%20pages%20it%20links%20to%20%28start%20with%20Concepts%20%26%20architecture%29.%20Then%20explain%20how%20Candybox%20works%3A%20where%20object%20bytes%20and%20the%20LSM%20index%20are%20stored%20in%20Apache%20BookKeeper%2C%20how%20partitions%20and%20fenced%20ownership%20keep%20writes%20consistent%2C%20what%20it%20does%20well%2C%20and%20its%20current%20limitations.%20Cite%20the%20pages%20you%20used."><img alt="Ask ChatGPT" src="https://img.shields.io/badge/Ask-ChatGPT-10A37F"></a>
  <a href="https://www.perplexity.ai/search?q=Read%20https%3A%2F%2Fpredatorray.github.io%2Fcandybox%2Fllms.txt%20and%20the%20Candybox%20documentation%20pages%20it%20links%20to%20%28start%20with%20Concepts%20%26%20architecture%29.%20Then%20explain%20how%20Candybox%20works%3A%20where%20object%20bytes%20and%20the%20LSM%20index%20are%20stored%20in%20Apache%20BookKeeper%2C%20how%20partitions%20and%20fenced%20ownership%20keep%20writes%20consistent%2C%20what%20it%20does%20well%2C%20and%20its%20current%20limitations.%20Cite%20the%20pages%20you%20used."><img alt="Ask Perplexity" src="https://img.shields.io/badge/Ask-Perplexity-1FB8CD?logo=perplexity&logoColor=white"></a>
  <a href="https://discord.gg/3MgWGeQMc"><img alt="Discord" src="https://img.shields.io/discord/1581809764931731499"></a>
</p>

---

Candybox is a **distributed, S3-like object store** written in Java. You create buckets and store
objects through a small TCP API, an S3-compatible HTTP gateway, or a command-line client, and Candybox
keeps them durable and replicated across a cluster.

Under the hood it is a **distributed LSM tree built on [Apache BookKeeper](https://bookkeeper.apache.org/)**.
Object data and the index live in BookKeeper's replicated, append-only ledgers. A single fenced owner
per bucket partition keeps reads and writes consistent during failover, and partitions are spread
evenly across the cluster.

> **Vocabulary**
>
> A **Box** is a bucket, <br>
> a **Candy** is an object, <br>
> a **CandyKey** is an object key, <br>
> and a **Syrup** is a data ledger that holds object bytes. <br>
> <i>(Candy in a box — that's the whole theme.)</i>

## Quick start

### With Docker Compose (recommended)

The bundled [`docker-compose.yml`](docker-compose.yml) starts ZooKeeper, 3 BookKeeper bookies, 3
Candybox nodes and the S3 gateway (on `:9711`) from the
[`zetaplusae/candybox`](https://hub.docker.com/r/zetaplusae/candybox) image:

```bash
docker compose up -d
docker compose run --rm cli create-box photos
echo 'hello candybox' | docker compose run --rm -T cli put photos hello.txt
docker compose run --rm cli get photos hello.txt   # -> hello candybox
```

Tear it down with `docker compose down` (add `-v` to also wipe the data volumes). The
[quick start guide](https://www.predatorray.me/candybox/docs/getting-started/quickstart/) walks through this in more detail.

### Kubernetes / Helm

The [Candybox Helm chart](candybox-charts/README.md) provides demo and production
configuration examples, optional BookKeeper/ZooKeeper, and external-cluster support.
Build it with `mvn -pl candybox-charts package`; release charts are published to
`oci://registry-1.docker.io/zetaplusae/candybox-chart` with the Maven release version.

### Download and Maven Central

Release **0.1.1** is out. The distribution archive is attached to the
[GitHub Release](https://github.com/predatorray/candybox/releases/tag/v0.1.1), and the Java client is on
Maven Central:

```xml
<dependency>
  <groupId>me.predatorray.candybox</groupId>
  <artifactId>candybox-client</artifactId>
  <version>0.1.1</version>
</dependency>
```

See [Installation](https://www.predatorray.me/candybox/docs/installation/) for all options.

### Web dashboard

The compose stack also starts a stateless admin service with a dashboard at
[`http://localhost:9713/ui/`](http://localhost:9713/ui/). It shows cluster topology, a box browser,
LSM internals and time-series charts. The same process serves a JSON API under `/api/*`; see
[Operations](https://www.predatorray.me/candybox/docs/operations/#admin--dashboard-api). To build the dashboard into the jar, add
`-Pfrontend` to the Maven build.

### S3 compatibility

The gateway is tested against the [`ceph/s3-tests`](https://github.com/ceph/s3-tests) suite. With
SigV4 auth and ACLs enabled, 224 of 838 boto3 functional tests pass (calibrated 2026-12-08). Versioning, SSE, POST object,
lifecycle, bucket policy, CORS, bucket tagging and Object Lock are not implemented yet (conditional
GET/HEAD, conditional writes and object tagging are);
requests for unimplemented subresources return `501 NotImplemented`, and requests that ask for
SSE are rejected rather than stored unencrypted. The per-family breakdown
is in [`compat/s3-tests/README.md`](compat/s3-tests/README.md#latest-calibration), and the
[S3 gateway docs](https://www.predatorray.me/candybox/docs/s3-gateway/) cover usage, range GET and multipart upload.

## Use Candybox in your CI

For tests that need an S3 endpoint, the `-standalone` image runs the whole cluster (ZooKeeper,
an in-process bookie, one node and the SigV4 S3 gateway) in a single container, like
`minio server`. **It is for development and testing only:** data is throwaway and is deleted when
the container stops. It is published as `zetaplusae/candybox:latest-standalone` (built from `main`)
and as `<version>-standalone` starting with the next release, or build it yourself with
`docker build --target standalone -t candybox:standalone .`.

```bash
docker run -d -p 9711:9711 -e CANDYBOX_S3_INITIAL_BUCKETS=test-bucket \
  zetaplusae/candybox:latest-standalone
# S3 at http://127.0.0.1:9711 (path-style), access key candybox, secret candyboxsecret; any
# signing region is accepted. The health check turns healthy once :9712/readyz returns 200.
```

GitHub Actions service container (the runner waits for the image's health check):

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
s3.start();
String endpoint = "http://" + s3.getHost() + ":" + s3.getMappedPort(9711); // path-style access
```

Without Docker, `bin/candybox-standalone` from the distribution starts the same single process
(S3 on `127.0.0.1:9711`; its embedded ZooKeeper and bookies listen on all interfaces, so keep it
off shared networks).
See [Standalone dev/test mode](OPERATIONS.md#standalone-devtest-mode) for every setting.

## Storing and retrieving objects

The `zetaplusae/candybox` image doubles as the command-line client: `candybox <args>` runs the CLI
instead of a storage node. Point it at a node with `CANDYBOX_SERVER` (or `-s host:port`):

```bash
alias candybox='docker run --rm -i --network candybox_default \
  -e CANDYBOX_SERVER=candybox-1:9709 -v "$PWD:/data" -w /data zetaplusae/candybox candybox'

candybox create-box photos
candybox put  photos cat.jpg cat.jpg --content-type image/jpeg
candybox get  photos cat.jpg out.jpg
candybox head photos cat.jpg            # size, content-type, checksum, metadata
candybox list photos                    # keys in the box
candybox help                           # full command list
```

From Java, use `CandyboxClient` in the `candybox-client` module. The
[command-line client docs](https://www.predatorray.me/candybox/docs/client/) list every command.

### Operations the sorted LSM tree makes cheap

Keys are stored sorted and object bytes sit behind small pointers, so a few operations that are
expensive in other S3-style stores are cheap here:

```bash
candybox list   photos --start a --end m --reverse   # bounded, reverse-order range scan
candybox copy   photos cat.jpg cat-copy.jpg          # zero-copy: shares the stored bytes
candybox rename photos cat.jpg pets/cat.jpg          # zero-copy move
candybox delete-range photos thumbnails/             # one range tombstone, not N deletes
```

- **Range scans** walk a `[start, end)` window in either direction.
- **`copy` and `rename`** point a new key at the same stored bytes, even across partitions. A
  same-partition `rename` is atomic; a cross-partition one is eventually atomic, so a reader may
  briefly see both keys.
- **`delete-range`** removes a prefix or key window with a single tombstone, and compaction reclaims
  the bytes later.

## Configuration

The node reads `conf/candybox.properties`. Any key can be overridden by an environment variable named
`CANDYBOX_<KEY>` (dots become underscores, upper-cased), such as `CANDYBOX_ZOOKEEPER_CONNECT`; the
environment value wins. The most common keys:

| Key | Meaning | Default |
|---|---|---|
| `node.id` | Cluster-unique node id. Falls back to the trailing number in `$HOSTNAME`. | — |
| `zookeeper.connect` | ZooKeeper connect string. | `127.0.0.1:2181` |
| `server.bind` | Address clients connect to. | `0.0.0.0:9709` |
| `server.advertised` | Address published to the cluster for routing. | bind address |
| `health.port` | HTTP port for `/healthz` (liveness), `/readyz` (503 while ZooKeeper is unreachable), `/metrics`. | `9710` |

The full list is in the [configuration reference](https://www.predatorray.me/candybox/docs/reference/configuration/).

## Running on Kubernetes

The root `Dockerfile` builds a node image from source (`docker build -t candybox:latest .`). A
`StatefulSet` and headless `Service` manifest is in `examples/kubernetes/`; `node.id` and the
advertised address are derived from the pod name. See [Operations](https://www.predatorray.me/candybox/docs/operations/#running-on-kubernetes)
for details.

## Architecture

Candybox is layered: an S3-like object API sits on a per-Box LSM engine, which talks to two narrow
SPIs, which run on Apache BookKeeper (durable ledgers) and ZooKeeper (coordination and metadata).

![Candybox architecture: client API, LSM engine, LedgerStore and Coordination SPIs, BookKeeper and ZooKeeper](docs/content/docs/architecture/architecture.excalidraw.svg)

### How it works

![How it works: writes and reads flow through the partition owner's WAL, memtable and SSTables, with object bytes in Syrups and the fencing token checked against a ZooKeeper lease](docs/content/docs/architecture/how-it-works.excalidraw.svg)

- **LevelDB-style LSM tree for the index.** Writes go to a memtable behind a write-ahead log, are
  flushed to immutable sorted SSTables, and are merged by background compaction. Reads merge the
  memtable and SSTables, newest wins.
- **Object bytes stay out of the tree.** They are written to Syrups, and the tree stores only a small
  pointer to each object, so compaction stays cheap however large the objects are.
- **BookKeeper ledgers as the durable medium.** SSTables, WALs, manifests and Syrups are all
  append-only replicated ledgers. Data is never mutated in place; updates and deletes are new appends.

Consistency rests on single, fenced ownership per partition. Each Box is split into a fixed number of
hash partitions, and exactly one node owns a partition at a time, under a ZooKeeper lease with a
fencing token that every state-changing operation carries. A stale former owner therefore cannot
corrupt the partition after a failover. An elected balancer spreads ownership across nodes, and writes
are stamped with a hybrid logical clock for last-writer-wins ordering.

Record formats and the fencing and handover protocol are in [`DESIGN.md`](DESIGN.md); see also the
[architecture docs](https://www.predatorray.me/candybox/docs/architecture/) and [`BOX_PARTITIONING_PLAN.md`](BOX_PARTITIONING_PLAN.md).

### Typical Kubernetes deployment

The [Helm chart](candybox-charts/README.md) runs stateless S3 gateway and admin deployments in front
of three Candybox nodes. A headless Service gives each node a stable address so clients can route
requests to the partition owner.

![Typical Kubernetes deployment: S3 gateway and admin services route to three Candybox nodes, backed by BookKeeper bookies and ZooKeeper with persistent volumes](docs/content/docs/architecture/kubernetes-deployment.excalidraw.svg)

This illustrates the chart's replicated baseline: three BookKeeper bookies store object bytes and
index ledgers on journal and ledger PVCs, while three ZooKeeper replicas persist coordination and
BookKeeper metadata. Candybox nodes use disposable local storage and recover their state from the
backends. The chart also runs BookKeeper AutoRecovery (omitted from the diagram).

Services are cluster-internal by default; an optional ingress exposes the S3 gateway, while the
dashboard can be reached through port-forwarding or a private authenticated proxy. The
[production configuration](candybox-charts/README.md#production-configuration) adds authentication,
workload placement, and a fourth bookie for ensemble replacement. Both backends can also be supplied
as external clusters.

## Building from source

Requires **Java 17+** and **Maven 3.9+**. Nothing else is needed; the integration tests run an
in-JVM BookKeeper and ZooKeeper.

```bash
mvn -q -DskipTests package   # build everything, including the distribution archive
mvn verify                   # unit and integration tests
```

Performance benchmarks (a local three-node cluster driven by warp, and the per-release DigitalOcean
run) are described in [benchmarks/README.md](benchmarks/README.md).
