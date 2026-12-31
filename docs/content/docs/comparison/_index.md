---
title: Candybox vs MinIO, Garage, SeaweedFS and Ceph
linkTitle: Comparison
description: How Candybox compares with MinIO, Garage, SeaweedFS and Ceph on S3 features, license, dependencies, copy, rename and prefix delete, and when to pick each.
weight: 35
---

# Candybox vs MinIO, Garage, SeaweedFS and Ceph

All five are self-hosted object stores with an S3 API. **For production data today, choose Garage,
SeaweedFS or Ceph.** Candybox is pre-`1.0`: its APIs, wire protocol and on-disk formats may still
change, and it passes 224 of the 838 tests in the `ceph/s3-tests` suite (calibrated 2026-12-08).

Candybox is worth trying if you often delete everything under a prefix, rename or copy large objects
in place, or already run Apache BookKeeper. It also has a throwaway
[single-container image]({{< relref "/docs/installation#single-container-devtest-image" >}}) for
integration tests.

This page was checked against each project's documentation and source code on 2026-12-31. The
[sources](#sources) are at the end.

## Which one to choose

- **Garage** suits a small team or a homelab with machines in several places. It is one binary with no
  external services, and it keeps copies in different zones. It has no versioning, Object Lock or
  bucket policies.
- **SeaweedFS** suits large numbers of small files, or data that is needed both over S3 and as a file
  system. Of the four active projects here, only SeaweedFS and Ceph have versioning, Object Lock and
  bucket policies, and SeaweedFS can start as a single process.
- **Ceph** suits an operations team that wants object, block and file storage from one cluster, with
  erasure coding and multi-site replication. It has the most parts to run.
- **MinIO** has a wide S3 feature set, but its
  [repository](https://github.com/minio/minio) says it is no longer maintained and points to AIStor,
  which has a free standalone edition and a paid distributed one. For a new open source deployment,
  pick something else.
- **Candybox** suits experiments, tests and workloads built on the operations in
  [Copy, rename and prefix delete](#copy-rename-and-prefix-delete), where you can accept a young
  project and its missing features.

## License and operation

| | Candybox | MinIO | Garage | SeaweedFS | Ceph |
|---|---|---|---|---|---|
| License | Apache-2.0 | AGPL-3.0 | AGPL-3.0 | Apache-2.0 | Mostly LGPL |
| Status | Pre-1.0, first release October 2026 | Source only, no longer maintained | Active | Active | Active |
| What you run | Storage nodes, S3 gateway, ZooKeeper, BookKeeper | One binary | One binary | Master, volume server, filer and S3 gateway, together or apart | Monitor, manager, OSD and gateway daemons |
| Data kept as | Replicas | Erasure coding | Replicas | Replicas, erasure coding for warm data | Replicas or erasure coding |
| Copies in several sites | No | Per bucket or whole site | Zones within one cluster | Between clusters | Between zones |

By default, Candybox writes object data to two bookies and its write-ahead log and manifest to three.

## S3 features

| | Candybox | MinIO | Garage | SeaweedFS | Ceph |
|---|---|---|---|---|---|
| Multipart upload | Yes | Yes | Yes | Yes | Yes |
| Versioning | No | Yes | No | Yes | Yes |
| Object Lock | No | Yes | No | Yes | Yes |
| Lifecycle rules | No | Yes | Expiration and aborting uploads | Expiration, no transitions | Yes |
| Bucket policy | No | Yes | No | Yes | Yes |
| ACLs | Yes | Accepted, not enforced | No, permissions per key and bucket | Yes | Yes |
| Bucket CORS | No | No, one setting per server | Yes | Yes | Yes |
| Server-side encryption (SSE) | No | S3, KMS and C | C only | S3, KMS and C | S3, KMS and C |
| Object tagging | Yes | Yes | In the 3.0 beta | Yes | Yes |
| Browser form upload (POST) | No | Yes | Yes | Yes | Yes |
| `CopyObject` between buckets | No | Yes | Yes | Yes | Yes |

The Candybox gateway also accepts path-style URLs only. A request for a feature marked "No" above
fails with an error, usually `501 NotImplemented`. The
[S3 gateway page]({{< relref "/docs/s3-gateway#compatibility" >}}) has the details.

## Copy, rename and prefix delete

S3 has no rename for ordinary buckets, so clients copy the object and delete the original. To delete
a prefix, they list it and send the keys in batches of up to 1,000. What that costs depends on the
store.

| | Candybox | MinIO | Garage | SeaweedFS | Ceph |
|---|---|---|---|---|---|
| `CopyObject` to a new key | Shares the stored bytes, same bucket only | Rewrites the bytes | Shares the stored blocks | Rewrites the bytes | Shares all but the first part of a large object, within one storage pool |
| Rename without copying | CLI and Java client | No | No | S3 `RenameObject`, unversioned buckets | No |
| Delete a prefix in one request | CLI and Java client | MinIO's own request header | No | Folder delete on the filer | No |

**Copying without moving bytes is not unique to Candybox.** Garage does it too, and so does Ceph for
large objects. If you need rename through an S3 SDK, SeaweedFS has it and Candybox does not: the
Candybox gateway answers `RenameObject` with `501 NotImplemented`.

Prefix delete is where Candybox differs most. `delete-range` writes one range tombstone to each
partition of the bucket, however many keys the prefix holds. Compaction and garbage collection free
the disk space later. SeaweedFS's folder delete goes through the entries one page at a time.

In the [published benchmark]({{< relref "/docs/operations/benchmarks" >}}) of Candybox 0.1.2, deleting
a prefix took 28 ms with 10,000 keys and 28 ms with 100,000, and copying a 1 GiB object took 16.5 ms
at the median. The other four stores have not been run on the same hardware, so this page makes no
speed comparison.

## Before you move from MinIO

List the S3 calls your application makes and check them against the
[S3 features](#s3-features) table. Versioning, Object Lock, bucket policies and lifecycle rules rule
out Candybox and, except for basic lifecycle rules, Garage. SeaweedFS and Ceph have all four.

To see whether Candybox handles your application, point its test suite at the
[single-container image]({{< relref "/docs/installation#single-container-devtest-image" >}}). That
image keeps no data after it stops, so never use it for anything you want to keep.

## Sources

- **MinIO:** [README](https://github.com/minio/minio), and the
  [router](https://github.com/minio/minio/blob/master/cmd/api-router.go) and
  [object handlers](https://github.com/minio/minio/blob/master/cmd/object-handlers.go) for ACLs, CORS
  and copying
- **Garage:** [S3 compatibility](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/),
  [goals](https://garagehq.deuxfleurs.fr/documentation/design/goals/),
  [features](https://garagehq.deuxfleurs.fr/documentation/reference-manual/features/), and
  [`copy.rs`](https://git.deuxfleurs.fr/Deuxfleurs/garage/src/branch/main-v2/src/api/s3/copy.rs)
- **SeaweedFS:** [README](https://github.com/seaweedfs/seaweedfs),
  [S3 API](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API),
  [RenameObject](https://github.com/seaweedfs/seaweedfs/wiki/S3-RenameObject), and the
  [copy handler](https://github.com/seaweedfs/seaweedfs/blob/master/weed/s3api/s3api_object_handlers_copy.go)
- **Ceph:** [S3 API](https://docs.ceph.com/en/latest/radosgw/s3/),
  [encryption](https://docs.ceph.com/en/latest/radosgw/encryption/),
  [multi-site](https://docs.ceph.com/en/latest/radosgw/multisite/), and
  [`rgw_rados.cc`](https://github.com/ceph/ceph/blob/main/src/rgw/driver/rados/rgw_rados.cc)
- **Candybox:** [S3 test results](https://github.com/predatorray/candybox/blob/main/compat/s3-tests/README.md)
  and [design limits](https://github.com/predatorray/candybox/blob/main/DESIGN.md#12-current-design-limits)

If something here is out of date, please
[open an issue](https://github.com/predatorray/candybox/issues).
