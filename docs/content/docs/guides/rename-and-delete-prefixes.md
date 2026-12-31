---
title: 'Rename S3 objects and delete prefixes without copying'
linkTitle: Rename and delete prefixes
description: 'S3 has no rename or delete-by-prefix call. See how to rename objects of any size and delete a whole prefix in milliseconds with Candybox, and the limits.'
weight: 2
---

# Rename objects and delete prefixes without copying data

Moving `incoming/video.mp4` to `library/video.mp4` sounds like a metadata change. On S3 it
rewrites the whole object, and deleting a "folder" sends its keys to the server one by one or in
batches. Candybox has a call for each.

## Why these are slow on S3

General purpose S3 buckets have no rename. `aws s3 mv` copies the object to the new key and then
deletes the old one, so the time grows with the object's size. AWS added a
[`RenameObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_RenameObject.html) call in 2025,
but only for directory buckets in the S3 Express One Zone storage class.

There is no call to delete a prefix either. `aws s3 rm --recursive` lists the keys and deletes them,
and [`DeleteObjects`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html) takes at
most 1,000 keys per request, so the time grows with the number of keys.

## Rename an object

Start a cluster and the `candybox` alias from the
[quick start]({{< relref "/docs/getting-started/quickstart" >}}), upload something through the S3
gateway, and rename it:

```bash
export AWS_ENDPOINT_URL=http://localhost:9711 AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummy

aws s3 mb s3://media
aws s3 cp video.mp4 s3://media/incoming/video.mp4

candybox rename media incoming/video.mp4 library/video.mp4

# video.mp4, with the same size, content type and ETag
aws s3 ls s3://media/library/
```

The index entry for the new key points at the bytes that are already stored, so nothing is copied. In
the [0.1.2 benchmark]({{< relref "/docs/operations/benchmarks#copy-rename-and-prefix-delete" >}}) a
1 GiB object took 20.6 s to upload and 4.3 ms to rename.

A rename works within one bucket. When the two keys hash to the same partition it is atomic. When they
do not, it took 33 ms in the same benchmark, and a reader may see both keys for a moment before the
old one disappears.

## Delete a prefix

```bash
# Everything under tmp/
candybox delete-range media tmp/

# A key range: logs from January to June (the end key is not included)
candybox delete-range media --start logs/2026-01 --end logs/2026-07
```

Each partition records one range tombstone, whether the range covers ten keys or a million. The
benchmark deleted a prefix of 100,000 keys in 28 ms; deleting the same keys one by one would have
taken about 67 s at the rate measured on that cluster.

The keys are gone from reads and listings as soon as the command returns. Compaction and garbage
collection free the disk space later. The range is deleted partition by partition, so a reader can
briefly see some of the keys but not others while the command runs, and there is no undo.

## From Java

```java
client.renameCandy("media", "incoming/video.mp4", "library/video.mp4", null);
client.deleteRangeByPrefix("media", "tmp/");
```

[Java client library]({{< relref "/docs/installation#java-client-library" >}}) shows how to add the
dependency and connect.

## From an S3 client

Rename and range delete are not S3 operations, so they need the `candybox` CLI or the Java client.
They work on the same buckets the S3 gateway serves.

`CopyObject` is an S3 operation, and within a bucket Candybox serves it without copying the bytes.
`aws s3 mv` and libraries that rename by copying and deleting therefore avoid the rewrite for objects
small enough for a single `CopyObject`. For larger objects most clients switch to a multipart copy
(`UploadPartCopy`), which does rewrite the bytes, so use `candybox rename` for those. Copying between
buckets is not supported.
