---
title: Performance benchmarks
description: Measured S3 throughput and latency, and the cost of copy, rename and prefix delete, for a Candybox release on a three-node DigitalOcean cluster, with how to reproduce them.
weight: 10
---

# Performance benchmarks

These are measurements of one release on one cluster, not guarantees. They show what the shipped
defaults deliver on modest cloud hardware, and they are the baseline that later releases are compared
with. Every release is benchmarked the same way, and its raw results are attached to its GitHub
Release.

## Candybox 0.1.2

Measured on 2026-12-14 by the
[Benchmark workflow](https://github.com/predatorray/candybox/actions/runs/49205474247). Raw data:
[`candybox-benchmark-0.1.2.tar.gz`](https://github.com/predatorray/candybox/releases/tag/v0.1.2)
on the release page.

### Setup

- **Cluster:** 3 storage hosts, each running one BookKeeper bookie, one Candybox node and one S3
  gateway; 1 ZooKeeper host; 1 load client
- **Storage hosts:** DigitalOcean `so-4vcpu-32gb`: 4 dedicated vCPUs, 32 GB RAM, local NVMe, region `nyc1`
- **Load client:** DigitalOcean `c-8`: 8 dedicated vCPUs, 16 GB RAM
- **Network:** 1.9 Gbit/s measured with `iperf3` from the client to each storage host
- **Disk:** 3,800–7,300 4 KiB writes per second with an fsync after each (`fio`), p99 fsync 0.39–0.50 ms
- **Software:** `zetaplusae/candybox:0.1.2`, `apache/bookkeeper:4.17.1`, `zookeeper:3.9`, all in
  Docker with host networking and bind-mounted local disks
- **Settings:** shipped defaults: object bytes go to 2 of the 3 bookies and index (WAL) entries to
  all 3, and a write is acknowledged once 2 bookies have fsynced it; 8 partitions per bucket; SigV4
  authentication on

### Copy, rename and prefix delete

These are the operations Candybox makes cheap: copy and rename point a new key at the stored bytes
instead of rewriting them, and deleting a prefix writes one range tombstone per partition instead of
deleting each object. Each table puts the operation next to the one that does grow with the data,
measured on the same cluster in the same run. They go through Candybox's native client, because S3
has no rename or delete-by-prefix call.

**Copy** (20 copies per size within one bucket):

| Object size | Upload the object | Copy, p50 | Copy, p90 |
|---:|---:|---:|---:|
| 1 KiB | 45 ms | 21.0 ms | 26.4 ms |
| 1 MiB | 55 ms | 16.4 ms | 19.4 ms |
| 64 MiB | 1.7 s | 15.3 ms | 17.7 ms |
| 1 GiB | 17.8 s | 16.5 ms | 19.8 ms |

**Rename** (20 renames per size and kind):

| Object size | Upload the object | Rename within a partition, p50 | Rename to another partition, p50 |
|---:|---:|---:|---:|
| 1 KiB | 36 ms | 4.0 ms | 35.6 ms |
| 64 MiB | 1.3 s | 4.0 ms | 32.7 ms |
| 1 GiB | 20.6 s | 4.3 ms | 33.2 ms |

A rename to another partition writes the new key on that partition's owner and then deletes the
old one through a durable intent, so it costs more than a rename within a partition. Neither grows
with the object's size.

**Delete by prefix** (1-byte objects; the last column extrapolates a key-by-key deletion rate of
about 1,500 keys per second, measured in the same run with 32 parallel deletes):

| Keys under the prefix | Write them | Delete the prefix | Delete them one by one (est.) |
|---:|---:|---:|---:|
| 1,000 | 1.5 s | 31 ms | 0.7 s |
| 10,000 | 15.0 s | 28 ms | 6.7 s |
| 100,000 | 151 s | 28 ms | 67 s |

After each prefix delete, listing the prefix returned no keys (11–23 ms). Deleted objects disappear
from reads and listings at once; their disk space is reclaimed later by compaction and garbage
collection.

### S3 throughput and latency

Measured through the S3 gateways with [warp](https://github.com/minio/warp) v1.8.2, spread
round-robin over the three gateways, with path-style requests and random (incompressible) data.
Each test runs for 3 minutes at 32 concurrent operations unless its name says otherwise, after a
30-second warm-up.

| Test | Ops/s | MiB/s | p50 | p99 | Bucket on |
|---|---:|---:|---:|---:|---|
| PUT 4 KiB | 883 | 3.4 | 31 ms | 112 ms | 3 nodes |
| PUT 1 MiB | 138 | 138 | 187 ms | 877 ms | 1 node |
| PUT 1 MiB, 4 concurrent | 99 | 99 | 34 ms | 156 ms | 1 node |
| PUT 64 MiB | 1.9 | 134 | 15.2 s | 23.5 s | 3 nodes |
| Multipart upload part (8 MiB) | 18.8 | 151 | 1.26 s | 3.14 s | 1 node |
| GET 4 KiB | 5,957 | 23 | 4.3 ms | 18.9 ms | 1 node |
| GET 1 MiB | 218 | 218 | 107 ms | 583 ms | 1 node |
| GET 64 MiB | 1.9 | 128 | 15.6 s | 31.5 s | 1 node |
| Range GET (1 MiB of 64 MiB) | 81 | 81 | 497 ms | 2.06 s | 1 node |
| HEAD 4 KiB | 14,534 | – | 1.6 ms | 8.1 ms | 3 nodes |
| LIST (ListObjectsV2) | 512 | – | 51 ms | 173 ms | 1 node |
| DeleteObjects (100 keys each) | 19.4 | – | 1.62 s | 3.29 s | 1 node |
| Mixed 1 MiB: GET (45%) | 110 | 110 | 109 ms | 723 ms | 1 node |
| Mixed 1 MiB: PUT (15%) | 37 | 37 | 155 ms | 721 ms | 1 node |
| Mixed 1 MiB: HEAD (30%) | 74 | – | 38 ms | 611 ms | 1 node |
| Mixed 1 MiB: DELETE (10%) | 25 | – | 53 ms | 691 ms | 1 node |

The multipart test uploads 160 MiB objects as 20 parts of 8 MiB, with 8 uploads of 4 parts each in
flight. The mixed test shares its 32 concurrent operations between the four operation types. Three
of the GET 64 MiB requests failed part-way (see below); every other request succeeded.

### Reading the numbers

- **"Bucket on" matters.** Each test writes to a new bucket, and a new bucket starts with all its
  partitions on the node that created it. The 0.1.2 balancer kept the number of partitions per node
  even across all buckets and moved a partition only off a node that held more than its fair share,
  so most test buckets stayed on one node. Releases after 0.1.2 also balance each bucket on its own
  and spread a new bucket over all live nodes within a few balancer rounds. Those tests measure what one node serves (still writing to all three
  bookies), not the whole cluster. It also makes runs differ: in an earlier run of the same release,
  GET 64 MiB landed on a different node and reached 221 MiB/s.
- **The three failed GETs** were 64 MiB downloads from the one node that held that whole bucket:
  the gateway's request for the next chunk to the node failed mid-download, so the client saw the
  connection close.
- **One run, one cluster.** Run-to-run variation on shared cloud hardware is typically 10–20%, and
  the storage hosts did not all have the same CPU model (two Xeon Platinum 8280, one 8358). Treat
  small differences between releases as noise.
- **Writes are durable.** A PUT returns only after its bytes and its index entry are fsynced on two
  bookies, so write latency includes replication and an fsync on every request.
- **Reads are mostly from memory.** The GET tests read 2.5–6.4 GB of data, which fits in the storage
  hosts' page cache, so they show the hot-data read path rather than cold reads from disk.
- **Deletes are batched.** Each DeleteObjects request removes 100 keys, so 19.4 requests per second
  is about 1,940 deleted objects per second.
- **What is not covered:** comparisons with other object stores, cold reads, and more than three
  nodes.

## Reproducing the benchmark

The harness lives in [`benchmarks/`](https://github.com/predatorray/candybox/tree/main/benchmarks),
with the design in
[`BENCHMARK_PLAN.md`](https://github.com/predatorray/candybox/blob/main/BENCHMARK_PLAN.md):

- From GitHub, run the *Benchmark* workflow with a DigitalOcean API token configured.
- From your own machine, `benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile standard`
  creates the same five droplets, runs the same tests and deletes the droplets afterwards. A
  `standard` run takes about an hour and costs a few dollars at DigitalOcean's list prices.
- `benchmarks/local.sh quick` runs a short profile against a three-node cluster on one Docker host,
  for trying the harness (its numbers are not comparable with the ones above).

See [`benchmarks/README.md`](https://github.com/predatorray/candybox/blob/main/benchmarks/README.md)
for the setup, the workload profiles, the result format and how to compare two runs.
