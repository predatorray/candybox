# Downstream S3 test migration: progress and gap log (working checkpoint)

Working file for the effort that swaps the S3 backend of well-known OSS projects' CI tests
(MinIO / LocalStack / RustFS ...) for the Candybox S3 gateway, to find Candybox's real-world S3
gaps. Gaps are collected here first and filed as GitHub issues at the end.
Candybox under test: `main` @ 545ab22 (2026-11-30).

## How to resume

1. `nohup dockerd >/tmp/dockerd.log 2>&1 &` (Docker is not started in cloud containers).
2. `compat/downstream/allinone/build.sh` builds `candybox-allinone:ci`, a single container
   (ZK + 3 bookies + node + SigV4 gateway, S3 :9711, readiness `GET :9712/readyz`).
   Or `docker compose -f compat/downstream/stack/docker-compose.yml up -d` after tagging a
   runtime image `candybox:ci` (multi-container, same credentials file).
3. Credentials: `candybox` / `candyboxsecret` (also `minioadmin` / `minioadmin` in the stack).
4. Downstream clones live in `/home/user/ds/<project>` (shallow). Patches are saved in
   `patches/<project>.patch` (fork branch name `candybox-s3-tests`).

## Projects

| Project | Upstream S3 backend in CI | Fork | Status |
|---|---|---|---|
| apache/arrow-rs-object-store | LocalStack 4.11 + RustFS (sig tests) | needs fork | tests run; gaps G1-G9 |
| apache/iceberg (aws integration) | RustFS via Testcontainers | needs fork | patched; local run blocked by Maven Central CDN 404s for new artifacts (guava 33.8.0, junit 6.1.3) |
| apache/paimon (paimon-s3, paimon-s3-impl) | MinIO via Testcontainers | needs fork | patched; G12 blocks all; with any-region discovery gateway 20/21 S3FileIOTest pass (STS G11) |
| apache/flink (flink-s3-fs-*) | SeaweedFS via Testcontainers (was MinIO) | predatorray/flink (2021 fork) | fixtures patched, build todo |
| apache/arrow (pyarrow tests) | `minio` binary spawned by conftest | needs fork | fixture patched; 78 pass, s3fs teardown failures = G13 |

## Gaps found (to be filed)

- **G1 (bug)**: `x-amz-copy-source` is URL-decoded twice (`S3Handler.copyObject`:
  `PathParts.parse(stripLeadingSlash(uriDecode(copySource)))` and the parse decodes again). Keys
  containing `%` (object_store stores non-ASCII path segments percent-encoded, e.g. key
  `%F0%9F%99%80/%F0%9F%98%80.parquet`) copy the wrong source -> 404 NoSuchKey. Repro: put key
  `pct%41key`, copy it -> `NoSuchKey key=pctAkey`. object_store `put_get_delete_list` (s3_test).
- **G2 (critical, data loss)**: unsupported subresources fall through to the base operation:
  `PUT /b/k?tagging|?retention|?legal-hold` overwrite the object body with the request XML;
  `DELETE /b/k?tagging` deletes the object; `DELETE /b?policy` deletes the bucket;
  `GET /b/k?tagging` returns the object bytes; `GET /b?policy` returns a ListBucketResult;
  `PUT /b?versioning|?lifecycle|?policy` answer 409 BucketAlreadyOwnedByYou. Must be 501
  NotImplemented (or real support). object_store `tagging` test sees a non-Tagging body.
- **G3**: conditional writes unsupported: `PUT` with `If-None-Match: *` (create-only) and
  `If-Match: <etag>` (CAS) are ignored -> object_store `put_opts` (PutMode::Create/Update),
  `copy_if_not_exists` (multipart mode: CompleteMultipartUpload with `If-None-Match: *`),
  presigned `signed_url_conditional_create_blocks_overwrite`. Expected 412 PreconditionFailed
  (and 409 ConditionalRequestConflict on races).
- **G4**: conditional GET/HEAD unsupported (`If-Match`, `If-None-Match`, `If-Modified-Since`,
  `If-Unmodified-Since`); object_store `get_opts` expects 412/304. (Already listed in README as
  unsupported.)
- **G5**: standard object headers not stored/returned: `Content-Disposition`,
  `Content-Encoding`, `Content-Language`, `Cache-Control`, `Expires` (only Content-Type and
  `x-amz-meta-*` round-trip). object_store `put_get_attributes`.
- **G6**: GET response override query params (`response-content-disposition`,
  `response-content-type`, `response-cache-control`, ...) ignored. object_store
  `signed_url_query_value_with_space`.
- **G7**: SSE headers (`x-amz-server-side-encryption: aws:kms|AES256`) accepted but not
  honoured/echoed; object_store `s3_encryption` expects the header echoed on GET. (README lists
  SSE as unsupported.) Candidate: SSE-S3 style "encrypt at rest + echo" or explicit 501.
- **G8**: object tagging (`x-amz-tagging` on PUT, Get/Put/DeleteObjectTagging) unsupported
  (see G2 for the dangerous fallback).
- **G9 (usability)**: no single-process / single-container mode comparable to `minio server`;
  downstream Testcontainers users need ZK + >=3 bookies + node + gateway. Prototype in
  `allinone/` (BookKeeper `localbookie 3` + node + gateway, ~45 s to ready).

- **G10 (integrity)**: `Content-MD5` and `x-amz-checksum-{crc32,crc32c,sha1,sha256,crc64nvme}`
  request headers are not verified on non-chunked PUT/UploadPart (only aws-chunked trailers are):
  a body that mismatches the header is stored with 200. Expected 400 `BadDigest` /
  `InvalidDigest` / `XAmzContentChecksumMismatch` (AWS: "The x-amz-checksum header doesn't match").
  object_store `signed_url_with_signed_checksum_header_is_enforced`. Also: checksums are not
  echoed back (`x-amz-checksum-*` on GET/HEAD with `x-amz-checksum-mode: ENABLED`).
- **G11**: no STS endpoint (`POST /` `Action=AssumeRole` -> 400) and no session-token (temporary
  credential) support in SigV4 (`X-Amz-Security-Token`). Paimon `testSessionTokenAuth` uses
  MinIO STS AssumeRole to get temp creds and then S3A `TemporaryAWSCredentialsProvider`.
- **G12 (compat)**: SigV4 credential-scope region must equal `s3.region` (default us-east-1),
  else 400 AuthorizationHeaderMalformed. MinIO (no region configured), SeaweedFS, RustFS,
  LocalStack accept any region. Paimon's fixture signs with `unused-region` while Hadoop S3A
  signs with `us-east-2` in the same suite -> no single `s3.region` works. Need an option to
  accept any region (`s3.region=*` or `s3.region.strict=false`), signature still verified with
  the client's scope region. Discovery used a scratch patch in `S3Authenticator` (line ~211).
- **G13 (bug, stale cache)**: after DeleteBucket, `GET /b?location` and `GET /b?versioning`
  return 200 for ~60 s (HEAD/list return 404 correctly). Never-existing buckets give
  NoSuchBucket. s3fs (`mkdir` checks `?location`) then skips re-creating the bucket, breaking
  pyarrow's s3fs fixture (create bucket / delete bucket per test). Looks like a Box descriptor
  cache in the gateway/client not invalidated on delete (and not consulted by HEAD).

## object_store notes

- Run: `TEST_INTEGRATION=1 AWS_ENDPOINT=http://127.0.0.1:9711 AWS_BUCKET=test-bucket
  AWS_ALLOW_HTTP=true AWS_COPY_IF_NOT_EXISTS=multipart AWS_CONDITIONAL_PUT=etag
  AWS_SERVER_SIDE_ENCRYPTION=aws:kms cargo test --features=aws --lib aws::` (+ creds).
- Result vs Candybox (lib aws::): 63 pass, 4 fail (s3_test, signed_url_conditional_create_blocks_overwrite,
  signed_url_query_value_with_space, test_instance_metadata [needs EC2 metadata mock, not S3]).
- Discovery-only per-step split of s3_test (not part of patch): fails put_get_delete_list (G1),
  get_opts (G4), s3_encryption (G7), put_get_attributes (G5), tagging (G2/G8),
  copy_if_not_exists (G3), put_opts (G3); passes listing, multipart, signing, pagination, copy.
