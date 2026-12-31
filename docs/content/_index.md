---
title: 'Candybox: open-source, self-hosted S3-compatible object storage'
linkTitle: Candybox
description: 'Candybox is an open-source, self-hosted, S3-compatible object store with a sorted LSM-tree index on Apache BookKeeper, zero-copy rename and fast prefix deletes.'
bookToc: false

# The home page is a React + MUI app (layouts/home.html, assets/js/home/). Everything it shows comes
# from the `home` block below, so copy changes need no JavaScript. Rules for this block:
#   - keys must be lowercase (Hugo lowercases front-matter keys);
#   - a `link` starting with "/" is a site page path and must exist (the build fails otherwise),
#     anything else is used as-is;
#   - "%release%" is replaced with params.candyboxRelease;
#   - `icon` names one of the icons registered in assets/js/home/icons.js.
# The Markdown body after this front matter is the page for visitors without JavaScript.
home:
  nav:
    - { label: Docs, link: /docs/getting-started }
    - { label: Architecture, link: /docs/architecture }
    - { label: S3 gateway, link: /docs/s3-gateway }
    - { label: Operations, link: /docs/operations }
  github: https://github.com/predatorray/candybox

  hero:
    announcement: { badge: New, text: "Candybox %release% is released", link: "https://github.com/predatorray/candybox/releases/tag/v%release%" }
    title: Object storage,
    highlight: sorted by design.
    subtitle: >-
      Candybox is an open-source, S3-compatible object store whose index is a sorted LSM tree on
      Apache BookKeeper. Range scans, zero-copy copy and rename, and prefix deletes are cheap
      operations, and every write is replicated before it is acknowledged.
    primary: { label: Get started, link: /docs/getting-started }
    secondary: { label: View on GitHub, link: "https://github.com/predatorray/candybox" }
    facts: [Apache License 2.0, S3-compatible gateway, Java 17]
    terminal:
      title: candybox — quick start
      lines:
        - { kind: comment, text: "# A 3-node cluster with an S3 gateway on :9711" }
        - { kind: cmd, text: "docker compose up -d" }
        - { kind: cmd, text: "export AWS_ENDPOINT_URL=http://localhost:9711" }
        - { kind: cmd, text: "aws s3 mb s3://photos" }
        - { kind: out, text: "make_bucket: photos" }
        - { kind: cmd, text: "aws s3 cp cat.jpg s3://photos/pets/" }
        - { kind: out, text: "upload: ./cat.jpg to s3://photos/pets/cat.jpg" }
        - { kind: comment, text: "# Zero-copy rename: the bytes never move" }
        - { kind: cmd, text: "candybox rename photos pets/cat.jpg pets/tom.jpg" }

  builton:
    title: Built on proven open-source foundations
    items: [Apache BookKeeper, Apache ZooKeeper, Netty, Java 17, S3 REST API, Kubernetes & Helm]

  stats:
    - { value: "O(1)", mono: true, label: "work to delete a whole prefix or key range" }
    - { value: "0 bytes", label: "moved by copy and rename" }
    - { value: "1", label: "fenced owner per partition, always" }
    - { value: "100%", label: "open source, Apache License 2.0" }

  features:
    eyebrow: Why Candybox
    title: An object store that understands key order
    subtitle: >-
      Object bytes live in replicated BookKeeper ledgers; a sorted LSM tree indexes them by key.
      That split turns the operations other stores make expensive into cheap ones.
    items:
      - icon: sort
        title: Sorted, bounded range scans
        text: Listing, prefix search and directory walks are sequential scans over a sorted index, forward or in reverse, within any key window.
        link: /docs/client
      - icon: copy
        title: Zero-copy copy and rename
        text: A copy or rename points a new key at the same stored bytes, even across partitions. Nothing is rewritten, so copying a 1 GiB object took 16.5 ms in our benchmark, about the same as 1 KiB.
        link: /docs/operations/benchmarks
      - icon: delete
        title: Constant-time prefix deletes
        text: delete-range drops a whole prefix or key window with one range tombstone per partition instead of one delete per object. In our benchmark, 100,000 keys were gone in 28 ms.
        link: /docs/operations/benchmarks
      - icon: cloud
        title: S3-compatible gateway
        text: A stateless, path-style S3 gateway with SigV4 authentication, ACLs, range GET and multipart upload. Point your existing SDKs and tools at it.
        link: /docs/s3-gateway
      - icon: shield
        title: Fenced single-owner partitions
        text: Each partition has exactly one owner under a ZooKeeper lease. Every append carries a fencing token, so failover cannot split the brain.
        link: /docs/architecture
      - icon: storage
        title: Durability by Apache BookKeeper
        text: The WAL, SSTables, manifest and object bytes all live in replicated, append-only BookKeeper ledgers. Data is never mutated in place.
        link: /docs/architecture

  architecture:
    eyebrow: How it works
    title: A distributed LSM tree on a replicated log
    subtitle: >-
      Each Box (bucket) is hash-partitioned. Every partition is an independent LSM tree with its own
      WAL, memtable, manifest and SSTables, owned by one node at a time.
    steps:
      - { title: Clients connect, text: "S3 SDKs and the AWS CLI go through the stateless gateway; the Java client and the candybox CLI talk to nodes directly and route each key to its partition's owner." }
      - { title: The owner stamps and logs, text: "The partition owner stamps a hybrid logical clock at ingest and appends to its WAL with its fencing token." }
      - { title: Bytes and index split, text: "Object bytes go to Syrup data ledgers; the LSM tree stores only small pointers to them, which is why copy and rename are free." }
      - { title: Compaction and GC reclaim, text: "Leveled compaction merges SSTables, and garbage collection reference-counts Syrups by segment before deleting them." }
    link: { label: Read the architecture guide, link: /docs/architecture }
    layers:
      - { name: Clients, items: [S3 SDKs, AWS CLI, Java client, candybox CLI] }
      - { name: Access, items: [S3 gateway · SigV4 · ACLs, Admin API & dashboard] }
      - { name: Candybox nodes, items: [Partition owners, "LSM engine: WAL · memtable · SSTables", Compaction & GC] }
    foundations:
      - { name: Apache BookKeeper, text: "WAL, SSTables, manifests and Syrup data ledgers" }
      - { name: Apache ZooKeeper, text: "Membership, fenced leases and partition metadata" }

  samples:
    eyebrow: Quick start
    title: From zero to a cluster in one command
    subtitle: >-
      The bundled Docker Compose stack starts ZooKeeper, three bookies, three Candybox nodes, the S3
      gateway and the web dashboard. Then use whichever interface you like.
    link: { label: Follow the quick start, link: /docs/getting-started/quickstart }
    items:
      - label: Compose
        code: |
          git clone https://github.com/predatorray/candybox.git && cd candybox
          docker compose up -d
          # S3 gateway   → http://localhost:9711
          # Dashboard    → http://localhost:9713/ui/
      - label: AWS CLI
        code: |
          export AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummy
          export AWS_ENDPOINT_URL=http://localhost:9711

          aws s3 mb s3://photos
          echo 'hello candybox' | aws s3 cp - s3://photos/hello.txt
          aws s3 ls s3://photos/
      - label: Candybox CLI
        code: |
          candybox create-box photos
          candybox put  photos cat.jpg cat.jpg --content-type image/jpeg
          candybox list photos --start a --end m --reverse   # bounded, reverse range scan
          candybox copy photos cat.jpg cat-copy.jpg          # zero-copy
          candybox delete-range photos thumbnails/           # one O(1) range tombstone
      - label: Maven
        code: |
          <dependency>
            <groupId>me.predatorray.candybox</groupId>
            <artifactId>candybox-client</artifactId>
            <version>%release%</version>
          </dependency>
      - label: CI
        code: |
          # Development and testing only: data is thrown away when the container stops.
          docker run -d -p 9711:9711 -e CANDYBOX_S3_INITIAL_BUCKETS=test-bucket \
            zetaplusae/candybox:latest-standalone

  cta:
    title: Ready to put some candy in a box?
    subtitle: Spin up a cluster in minutes, or read how the storage engine works.
    primary: { label: Get started, link: /docs/getting-started }
    secondary: { label: Read the docs, link: /docs }

  footer:
    tagline: A self-hosted, distributed object store with a sorted LSM-tree index on Apache BookKeeper.
    columns:
      - title: Documentation
        links:
          - { label: Getting started, link: /docs/getting-started }
          - { label: Installation, link: /docs/installation }
          - { label: Architecture, link: /docs/architecture }
          - { label: Compared with MinIO and others, link: /docs/comparison }
          - { label: S3 gateway, link: /docs/s3-gateway }
          - { label: S3 server for tests, link: /docs/guides/s3-server-for-tests }
          - { label: Operations, link: /docs/operations }
          - { label: Configuration reference, link: /docs/reference/configuration }
      - title: Get Candybox
        links:
          - { label: GitHub releases, link: "https://github.com/predatorray/candybox/releases" }
          - { label: Docker Hub, link: "https://hub.docker.com/r/zetaplusae/candybox" }
          - { label: Maven Central, link: "https://central.sonatype.com/artifact/me.predatorray.candybox/candybox-client" }
          - { label: Javadoc, link: "https://javadoc.io/doc/me.predatorray.candybox/candybox-client" }
      - title: Community
        links:
          - { label: Source code, link: "https://github.com/predatorray/candybox" }
          - { label: Issues, link: "https://github.com/predatorray/candybox/issues" }
          - { label: Discussions, link: "https://github.com/predatorray/candybox/discussions" }
          - { label: License, link: "https://github.com/predatorray/candybox/blob/main/LICENSE" }
    legal: >-
      Apache, Apache BookKeeper and Apache ZooKeeper are trademarks of the Apache Software
      Foundation. Amazon S3 is a trademark of Amazon.com, Inc. Candybox is not affiliated with or
      endorsed by either.
---

# Candybox: self-hosted, S3-compatible object storage

> [!TIP]
> **A self-hosted, distributed object store with a sorted LSM-tree index on Apache BookKeeper.**

Candybox is a **distributed, S3-like object store** written in Java. You create *buckets* and store
*objects* in them through a small TCP API, a command-line client, or an S3-compatible HTTP gateway;
Candybox keeps those objects durable and replicated across a cluster.

Under the hood it is a **distributed LSM tree built on [Apache BookKeeper](https://bookkeeper.apache.org/)**:
object data and index live in BookKeeper's replicated, append-only ledgers, and a single fenced owner
per bucket partition keeps reads and writes consistent during failover, with partitions spread evenly
across the cluster.

Because keys are stored sorted and object bytes live behind small pointers, Candybox offers a few
operations an S3-style store cannot do cheaply: bounded / reverse-order range scans, zero-copy
`copy` / `rename`, and `delete-range` over a whole prefix or key window in constant work. The
[performance benchmarks]({{< relref "/docs/operations/benchmarks" >}}) measure them: copying a 1 GiB
object took 16.5 ms, and deleting a prefix of 100,000 keys took 28 ms.

## Where to start

- 🚀 **[Get started]({{< relref "/docs/getting-started" >}})** — spin up a full cluster with Docker
  Compose, store your first object, and learn the vocabulary.
- 🧩 **[Concepts & architecture]({{< relref "/docs/architecture" >}})** — how the LSM engine,
  BookKeeper ledgers, and fenced ownership fit together.
- ☁️ **[S3 gateway]({{< relref "/docs/s3-gateway" >}})** — use Candybox from any S3 SDK or tool, with
  optional SigV4 auth and ACLs.
- 🧪 **[S3 server for tests]({{< relref "/docs/guides/s3-server-for-tests" >}})** — run Candybox as a
  single throwaway container for integration tests, with Testcontainers or in GitHub Actions.

## Vocabulary

| Term | Meaning |
|---|---|
| **Box** | a bucket |
| **Candy** | an object |
| **CandyKey** | an object key |
| **Syrup** | a data ledger that holds object bytes |

*(Candy in a box — that's the whole theme.)*

---

Candybox is open source under the [Apache License 2.0](https://github.com/predatorray/candybox/blob/main/LICENSE).
The source lives on [GitHub](https://github.com/predatorray/candybox).
