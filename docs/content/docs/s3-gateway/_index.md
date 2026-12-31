---
title: 'S3-compatible gateway: SDK setup, SigV4 and multipart'
linkTitle: S3 gateway
description: 'Use Candybox from the AWS CLI or any S3 SDK: path-style endpoint, SigV4 authentication, ACLs, range GET, multipart upload, tagging, and what is not supported.'
weight: 50
---

# S3-compatible gateway

The `candybox-s3-gateway` module is a **path-style, S3-compatible HTTP gateway** built on Netty that
translates the S3 REST/XML API onto the Candybox client. It is stateless and runs behind an HTTP(S)
load balancer. In the bundled Compose stack it listens on `:9711`.

It supports optional **SigV4 authentication** and **S3 ACL enforcement**, so multi-user and
cross-account access patterns work the way S3 SDKs expect. With `s3.sts.enabled=true` it also
serves STS `AssumeRole` / `GetSessionToken` on the same port and accepts the temporary credentials
they return (session tokens in `x-amz-security-token`); a session has exactly the permissions of
the key that requested it. See the operations guide for configuration.

## Using it from an S3 SDK

Point any S3 client at the gateway endpoint with path-style addressing. For example, with the AWS CLI:

```bash
export AWS_ACCESS_KEY_ID=dummy
export AWS_SECRET_ACCESS_KEY=dummy
export AWS_ENDPOINT_URL=http://localhost:9711

aws s3 mb s3://photos
echo 'hello candybox' | aws s3 cp - s3://photos/hello.txt
aws s3 ls s3://photos/
```

The dummy credentials are only there so the AWS CLI can sign requests on a fresh machine with no
credentials configured; use real keys if the gateway has SigV4 authentication enabled.

If you only need an S3 endpoint for a test suite, the
[local S3 server for integration tests]({{< relref "/docs/guides/s3-server-for-tests" >}}) runs the
gateway and everything behind it in one container.

## Range GET and multipart upload

Object reads accept HTTP `Range: bytes=A-B` (also `bytes=A-` and `bytes=-N`) and return `206 Partial
Content` with the right `Content-Range`; multi-range requests are rejected.

GET and HEAD honour the conditional request headers. `If-Match` (a list of ETags or `*`) and
`If-Unmodified-Since` return `412 PreconditionFailed` when they do not hold; `If-None-Match` and
`If-Modified-Since` return `304 Not Modified`, with the `ETag` and `Last-Modified` headers and no
body, when the client's copy is current. They follow the RFC 9110 order: `If-Match` takes
precedence over `If-Unmodified-Since`, `If-None-Match` over `If-Modified-Since`, and all of them are
evaluated before `Range`. Dates compare at one-second precision, and an invalid date is ignored.
A ranged GET with a matching `If-Match` is checked frame by frame against the same content (its
CRC32C and length): if the object is overwritten while a multi-frame body streams, the connection
is closed instead of mixing bytes. This is a content check, not a pin to one stored object version.

A single `PutObject` or `UploadPart` body may be up to `s3.max-object-bytes` (5 GiB by default). A
body larger than one node frame (16 MiB) is streamed to the node as it arrives, in 4 MiB pieces,
instead of being held in memory, and nothing is stored unless the whole body arrives and passes its
integrity checks. Such a signed upload must send `x-amz-content-sha256`, which the AWS SDKs do.
Each streamed upload runs on a thread of its own, so slow uploads do not delay other requests; a
gateway streams at most `s3.streamed-uploads.max` (64 by default) at once and answers one more
with a retriable `503 SlowDown`.

Multipart upload is fully wired through the gateway: `CreateMultipartUpload` / `UploadPart` /
`CompleteMultipart` / `AbortMultipartUpload`, plus `UploadPartCopy` and `ListMultipartUploads` /
`ListParts`. Background TTL sweeps abandon stale uploads after `multipart.upload.ttl.millis` (7 days by
default).

## Object tagging

`GetObjectTagging`, `PutObjectTagging` and `DeleteObjectTagging` (`?tagging` on an object) are
supported, as is `x-amz-tagging` on `PutObject` and `CreateMultipartUpload` (applied when the
upload completes). `CopyObject` keeps the source's tags unless `x-amz-tagging-directive: REPLACE`
asks for the request's `x-amz-tagging`. GET and HEAD return `x-amz-tagging-count`. An object has at
most 10 tags with keys of 1–128 and values of up to 256 characters; anything else is
`400 InvalidTag`. Changing the tags keeps the object's ETag and `Last-Modified`. Reading tags needs
read access to the bucket, or ownership or a `READ_ACP` grant on the object (a `public-read` object
does not expose its tags); changing them needs write access to the bucket. Bucket tagging is not
supported.

## Upload integrity

A `Content-MD5` header is verified against every request body (`400 InvalidDigest` when malformed,
`400 BadDigest` on mismatch). `PutObject` and `UploadPart` also verify one
`x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}` value (header or `aws-chunked` trailer)
against the received bytes before storing anything, and reject a mismatch with `400 BadDigest`.
The verified checksum is echoed in the response; an algorithm declared without a matching checksum
value is rejected with `400 InvalidRequest`. Checksums are not stored, so `GET` / `HEAD` with
`x-amz-checksum-mode: ENABLED` and `CompleteMultipartUpload` / `ListParts` return no checksum
headers or fields.

## Compatibility

The gateway's S3 compatibility is verified against the industry-standard
[`ceph/s3-tests`](https://github.com/ceph/s3-tests) suite. The latest calibration runs the gateway
with **SigV4 auth + S3 ACLs enabled**: **224 / 838** boto3 functional tests pass, zero suite errors.
The extra passes over an unauthenticated gateway are the multi-user / ACL / cross-account-access tests
that real authentication unlocks (`bucket_acl_*`, `object_acl_*`, `access_bucket_*`, anonymous-access
and bad-auth checks).

The remaining gaps the v1 gateway does not yet implement are **versioning, SSE, POST object,
lifecycle, bucket policy, CORS, bucket tagging, and Object Lock** (conditional GET/HEAD,
conditional writes and object tagging are supported). Requests for these
unimplemented subresources (for example bucket `?tagging` or `?policy`) return `501 NotImplemented`
rather than falling through to the plain object or bucket operation. Requests that ask for SSE
fail (`501 NotImplemented` for SSE-S3 / SSE-KMS, `400 InvalidArgument` for SSE-C) instead of
storing the object unencrypted. See
[`compat/s3-tests/README.md`](https://github.com/predatorray/candybox/blob/main/compat/s3-tests/README.md)
for the family-by-family breakdown, and
[`S3_GATEWAY_PLAN.md`](https://github.com/predatorray/candybox/blob/main/S3_GATEWAY_PLAN.md) /
[`AUTH_PLAN.md`](https://github.com/predatorray/candybox/blob/main/AUTH_PLAN.md) for the design.
