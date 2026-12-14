---
title: Performance benchmarks
description: Measured S3 throughput and latency of a Candybox release on a three-node DigitalOcean cluster, how the numbers were produced, and how to reproduce them.
weight: 10
---

# Performance benchmarks

These are measurements of one release on one cluster, not guarantees. They show what the shipped
defaults deliver on modest cloud hardware, and they are the baseline that later releases are compared
with. Every release is benchmarked the same way, and its raw results are attached to its GitHub
Release.

## Candybox 0.1.2

Measured on 2026-12-13 by the
[Benchmark workflow](https://github.com/predatorray/candybox/actions/runs/49178918512). Raw data:
[`candybox-benchmark-0.1.2.tar.gz`](https://github.com/predatorray/candybox/releases/tag/v0.1.2)
on the release page.

### Setup

- **Cluster:** 3 storage hosts, each running one BookKeeper bookie, one Candybox node and one S3 gateway; 1 ZooKeeper host; 1 load client
- **Storage hosts:** DigitalOcean `so-4vcpu-32gb`: 4 dedicated vCPUs, 32 GB RAM, local NVMe, region `nyc1`
- **Load client:** DigitalOcean `c-8`: 8 dedicated vCPUs, 16 GB RAM
- **Network:** 1.9 Gbit/s measured with `iperf3` from the client to each storage host
- **Disk:** 4,000–6,900 4 KiB writes per second with an fsync after each (`fio`), p99 fsync 0.37–0.48 ms
- **Software:** `zetaplusae/candybox:0.1.2`, `apache/bookkeeper:4.17.1`, `zookeeper:3.9`, all in Docker with host networking and bind-mounted local disks
- **Settings:** Shipped defaults: object bytes go to 2 of the 3 bookies and index (WAL) entries to all 3, and a write is acknowledged once 2 bookies have fsynced it; 8 partitions per bucket; SigV4 authentication on
- **Load:** [warp](https://github.com/minio/warp) v1.8.2 spread round-robin over the 3 gateways, path-style requests, random (incompressible) data; each test runs 3 minutes at 32 concurrent operations after a 30-second warm-up

### Results

Each test ran at 32 concurrent operations unless its name says otherwise.

| Test | Ops/s | MiB/s | p50 | p99 |
|---|---:|---:|---:|---:|
| PUT 4 KiB | 910 | 3.6 | 31 ms | 108 ms |
| PUT 1 MiB | 152 | 152 | 169 ms | 879 ms |
| PUT 1 MiB, 4 concurrent | 96 | 96 | 34 ms | 386 ms |
| PUT 64 MiB | 2.2 | 150 | 13.5 s | 24.3 s |
| Multipart upload part (8 MiB) | 18.7 | 150 | 1.25 s | 3.19 s |
| GET 4 KiB | 5,845 | 23 | 4.4 ms | 17 ms |
| GET 1 MiB | 221 | 221 | 86 ms | 655 ms |
| GET 64 MiB | 3.3 | 221 | 8.4 s | 15.3 s |
| Range GET (1 MiB of 64 MiB) | 160 | 160 | 162 ms | 641 ms |
| HEAD 4 KiB | 10,229 | – | 1.9 ms | 14 ms |
| LIST (ListObjectsV2) | 535 | – | 53 ms | 167 ms |
| DeleteObjects (100 keys each) | 19.5 | – | 1.59 s | 3.14 s |
| Mixed 1 MiB: GET (45%) | 130 | 130 | 93 ms | 568 ms |
| Mixed 1 MiB: PUT (15%) | 43 | 43 | 130 ms | 606 ms |
| Mixed 1 MiB: HEAD (30%) | 87 | – | 43 ms | 473 ms |
| Mixed 1 MiB: DELETE (10%) | 29 | – | 45 ms | 538 ms |

The multipart test uploads 160 MiB objects as 20 parts of 8 MiB, with 8 uploads of 4 parts each in
flight. The mixed test shares its 32 concurrent operations between the four operation types.

No request failed in any test.

### Reading the numbers

- **One run, one cluster.** Run-to-run variation on shared cloud hardware can be 10–20%, and the
  storage hosts did not all have the same CPU model (one Xeon Platinum 8358, two 8280). Treat small
  differences between releases as noise.
- **Writes are durable.** A PUT returns only after its bytes and its index entry are fsynced on two
  bookies, so write latency includes replication and an fsync on every request.
- **Reads are mostly from memory.** The GET tests read 2.5–6.4 GB of data, which fits in the storage
  hosts' page cache, so they show the hot-data read path rather than cold reads from disk.
- **Large objects reach about 150 MiB/s for writes and 220 MiB/s for reads** across the cluster, at
  32 concurrent 64 MiB requests. Latency at that concurrency is queueing: 32 requests share the same
  bandwidth.
- **Deletes are batched.** Each DELETE request removes 100 keys, so 19.5 requests per second is
  about 1,950 deleted objects per second.
- **What is not covered**: comparisons with other object stores, cold reads, more than three nodes,
  and Candybox-specific operations such as zero-copy copy and rename.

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
