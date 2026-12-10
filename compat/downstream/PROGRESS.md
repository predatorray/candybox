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

## Filed issues (2026-11-30)

Parent #236; sub-issues #237 subresource fall-through (G2), #238 copy-source double decode (G1),
#239 SigV4 canonicalization (G14), #240 any-region (G12), #241 stale ACL cache (G13),
#242 conditional writes (G3+G17), #243 conditional reads (G4), #244 system metadata + response-*
(G5+G6), #245 checksums (G10), #246 multipart ETag (G16), #247 in-place copy (G15),
#248 16 MiB PUT/part cap (G18), #249 SSE (G7), #250 tagging (G8), #251 STS (G11),
#252 single-container image (G9), #253 MD5 ETags (G19).
Remaining: forks for non-Flink projects (user must fork; then push `patches/*.patch`), and the
open Flink S3A HA hang lead.

## Projects

| Project | Upstream S3 backend in CI | Fork | Status |
|---|---|---|---|
| apache/arrow-rs-object-store | LocalStack 4.11 + RustFS (sig tests) | needs fork | tests run; gaps G1-G9 |
| apache/iceberg (aws integration) | RustFS via Testcontainers | needs fork | patched; local run blocked by Maven Central CDN 404s for new artifacts (guava 33.8.0, junit 6.1.3) |
| apache/paimon (paimon-s3, paimon-s3-impl) | MinIO via Testcontainers | needs fork | patched; G12 blocks all; with any-region discovery gateway 20/21 S3FileIOTest pass (STS G11) |
| apache/flink (flink-s3-fs-*) | SeaweedFS via Testcontainers (was MinIO) | predatorray/flink branch `candybox-s3-tests` pushed | native module: all ITs pass (HA job/app, recoverable writer, CRT, metrics); base: G12 blocks SeaweedFsTestContainerTest (6) and hadoop/presto ITs |
| apache/opendal (core behavior, services-s3) | SeaweedFS (docker compose) | needs fork | `candybox_s3` service action; 82 pass / 79 fail (G14 dominates; also G3-G6, G10, G15-G17) |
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
  Root cause: `S3Router.route` falls through to PUT_OBJECT/GET_OBJECT/DELETE_OBJECT (and bucket
  CREATE_BUCKET/LIST_OBJECTS/DELETE_BUCKET) for any query name it does not know. Same hazard for
  `DELETE /b/k?versionId=...` (deletes the live object) and `GET ?versionId=`.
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
  return 200 for ~5 s (HEAD/list return 404 correctly). Root cause: `S3Handler` answers
  GET_BUCKET_LOCATION / GET_BUCKET_VERSIONING with static XML without checking existence; the
  only existence check is the ACL lookup in `S3AccessControl`, whose 5 s `TtlCache` is not
  invalidated by DELETE_BUCKET (`cache.invalidate(box)` exists but is not called there).
  s3fs `mkdir` probes `?location` and then skips CreateBucket, so pyarrow's s3fs fixture
  (create bucket / delete bucket per test) fails 32 tests with NoSuchBucket.

- **G14 (bug, SigV4)**: canonical request built from the *wire* encoding: `SigV4.canonicalUri`
  returns the raw path and `canonicalQueryString` uses raw query values. AWS requires
  UriEncode(decoded) (unreserved `A-Za-z0-9-._~` only; `/` kept in path, encoded in query). Clients
  that send reserved chars unencoded (OpenDAL/reqsign: `prefix=a/b/&delimiter=/`, keys with
  `!'()`; curl `--aws-sigv4` with raw `/` in query) get 403 SignatureDoesNotMatch. OpenDAL: all
  ~25 list tests, create_dir, stat_dir, remove_all, *_special_chars fail with 403.
  Repro: `curl --aws-sigv4 aws:amz:us-east-1:s3 --user k:s "http://127.0.0.1:9711/b?list-type=2&prefix=a/b/"`.

- **G15**: in-place CopyObject (source == destination) with `x-amz-metadata-directive: REPLACE`
  returns 400; AWS allows it (the standard way to change metadata/content-type). Also check that
  REPLACE on a copy to another key applies new Content-Type / `x-amz-meta-*`. OpenDAL
  `test_copy_with_user_metadata_in_place`, `test_copy_with_content_language_in_place`.
- **G16**: multipart ETag inconsistent: CompleteMultipartUpload returns `"<crc>-<N>"` but
  HEAD/GET/List return `"<crc>"` for the same object. Must be identical everywhere (AWS form
  `"<hex>-<partCount>"`). OpenDAL `test_writer_return_metadata`.
- **G17**: conditional delete unsupported: `DELETE` with `If-Match: <etag>` and DeleteObjects
  `<ETag>` per object ignored (deletes anyway). OpenDAL `test_delete_with_if_match_*`,
  `test_batch_delete_with_if_match`, `test_delete_if_not_changed`. Engine already has
  `BoxEngine.deleteCandyConditional(key, expectedHlc)`. Also conditional copy
  (`x-amz-copy-source-if-match/-none-match/-modified-since/-unmodified-since`, and
  `If-None-Match: *` on CopyObject) ignored: OpenDAL `test_copy_with_if_match_mismatch`,
  `test_copy_with_if_not_exists_to_existing_file`.
- G10 addendum: PUT/UploadPart responses must echo `x-amz-checksum-<alg>` when the request carried
  one (OpenDAL: "service completed the write without confirming the checksum").
- G5 addendum: Content-Language lost on multipart (CreateMultipartUpload headers) and presigned PUT.

- **G18 (limit)**: single PUT and each UploadPart are capped at ~16 MiB (`S3GatewayConfig.maxRequestBodyBytes`
  = min(`s3.max-object-bytes`, node frame inline cap); DESIGN.md "Max protocol frame 16 MiB"); larger
  bodies get 400 EntityTooLarge. AWS allows 5 GiB per PUT/part. Breaks common client defaults:
  Hadoop S3A `fs.s3a.multipart.size`=64M, Iceberg S3FileIO multipart 32 MiB, OpenDAL
  `test_writer_copy_from_interleaved` (18 MiB PUT). Needs streamed/chunked data frames between
  gateway and node (and no full-request aggregation in the gateway: `S3GatewayServer` uses
  HttpObjectAggregator -> whole body in heap).
- OpenDAL with a discovery gateway (any region + G14 canonicalization fix): 112 pass / 49 fail;
  every remaining failure maps to G3, G4, G5, G6, G10, G15, G16, G17, G18.

- **G19**: CRC32C-derived ETags break AWS SDK for Java v1 PutObject (client-side MD5 == ETag check):
  Flink base `SeaweedFsTestContainerTest#testPutObject` -> "Unable to verify integrity of data upload".
- Iceberg: 66/75 pass; TestObjectStoreUtil (G3), TestS3RestSigner 7/7 (G12, region us-west-2; all pass
  with any-region), 1 env-only. Flink hadoop HA ITs hang (unconfirmed lead, see parent issue draft).
- Issue drafts: `issues/00-parent.md` + `issues/01..17-*.md`; footer `issues/_common.md`.

## object_store notes

- Run: `TEST_INTEGRATION=1 AWS_ENDPOINT=http://127.0.0.1:9711 AWS_BUCKET=test-bucket
  AWS_ALLOW_HTTP=true AWS_COPY_IF_NOT_EXISTS=multipart AWS_CONDITIONAL_PUT=etag
  AWS_SERVER_SIDE_ENCRYPTION=aws:kms cargo test --features=aws --lib aws::` (+ creds).
- Result vs Candybox (lib aws::): 63 pass, 4 fail (s3_test, signed_url_conditional_create_blocks_overwrite,
  signed_url_query_value_with_space, test_instance_metadata [needs EC2 metadata mock, not S3]).
- Discovery-only per-step split of s3_test (not part of patch): fails put_get_delete_list (G1),
  get_opts (G4), s3_encryption (G7), put_get_attributes (G5), tagging (G2/G8),
  copy_if_not_exists (G3), put_opts (G3); passes listing, multipart, signing, pagination, copy.

## Re-verification on main @ 98c85e4 (2026-12-10, image candybox-standalone built from main)

- object_store: CI env with SSE-KMS -> every write 501 (SSE still unsupported, #249). Without SSE:
  65/67 lib aws:: (s3_test fails on empty `start-after=` -> 400 "CandyKey must be a non-empty
  string"; same for empty `marker=`); signature-enforcement 10/10; s3_test per-step split 18/22
  (all 4 failures = empty start-after).
- OpenDAL: 158/161; remaining 3 = multipart full-object checksums (CreateMPU ignores
  x-amz-checksum-algorithm/type, Complete neither verifies nor echoes the whole-object CRC,
  HEAD/GET with checksum mode return nothing, ListParts has no checksums).
- pyarrow: 98 pass; 2 need real AWS. (The earlier fileinfos failure came from my module order.)
- Iceberg: 75/76; 1 env-only (ambient AWS_* env in sandbox).
- Paimon: 51/52; testSessionTokenAuth needs STS, which the standalone image leaves off and only
  starts with a hand-made credentials file holding s3.sts.key.*; with that, S3FileIOTest 21/21.
- Flink: native all ITs pass; base 6/6; S5Cmd ITs pass; hadoop/presto HA ITs time out because the
  test lists with prefix "/test-cluster/jrs" (leading slash) - SeaweedFS/MinIO strip it, AWS and
  Candybox do not (AWS-correct; test relies on a MinIO-ism).
- Also observed: Object Lock silently accepted (bucket flag, x-amz-object-lock-* on PUT/MPU; locked
  object deletable); x-amz-storage-class accepted but not returned.
