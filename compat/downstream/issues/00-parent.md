S3 compatibility gaps found by running well-known projects' S3 test suites against Candybox

## Summary

To get a real-world picture of Candybox's S3 compatibility beyond ceph/s3-tests, I took the S3 integration tests that well-known open-source projects run in CI against a locally deployed S3 server (MinIO, SeaweedFS, RustFS, LocalStack) and pointed them at the Candybox S3 gateway. **Only the backend-specific fixture or CI wiring changed; no test logic was altered.** Every failure was triaged to a root cause in Candybox. Each distinct gap is a sub-issue (#237–#253) with reproduction steps, code pointers, a proposed fix, and acceptance criteria, so it can be resolved independently.

Candybox under test: `main` @ `545ab22` (2026-11-30). The gateway has SigV4 auth enabled and runs as a single node plus 3 bookies.

## Harness (branch `claude/s3-compat-gaps-analysis-1y5nrr`, folder `compat/downstream/`)

- `allinone/`: `build.sh` builds `candybox-allinone:ci`, a **single container** with ZooKeeper and 3 bookies (BookKeeper `localbookie`), one node, and the SigV4 gateway. S3 is on `:9711`, readiness at `GET :9712/readyz`, and credentials come from `CANDYBOX_S3_ACCESS_KEY` / `CANDYBOX_S3_SECRET_KEY` (default `candybox` / `candyboxsecret`). It works as a drop-in for single-container MinIO/SeaweedFS/RustFS fixtures (productizing it: #252).
- `stack/docker-compose.yml`: the same topology as `compat/s3-tests/docker-compose.ci.yml`, but multi-container, using a prebuilt `candybox:ci` image.
- `patches/*.patch`: the downstream changes (one commit per project, branch `candybox-s3-tests`).
- `PROGRESS.md`: the raw working log with every observation.
- Docker isn't started in cloud containers: `nohup dockerd &`. The image is built from the host-built dist, because Maven inside Docker has no proxy.

## Projects and results

| Project | Upstream S3 backend | What changed | Result on Candybox |
|---|---|---|---|
| [apache/arrow-rs-object-store](https://github.com/apache/arrow-rs-object-store) `aws::` integration tests (`TEST_INTEGRATION=1`, CI env incl. `AWS_CONDITIONAL_PUT=etag`, `AWS_COPY_IF_NOT_EXISTS=multipart`, `AWS_SERVER_SIDE_ENCRYPTION=aws:kms`) | LocalStack 4.11 + RustFS | `.github/workflows/ci.yml`: Candybox container replaces LocalStack/RustFS | 63/67 lib `aws::` tests pass, plus 7/10 signature-enforcement tests. The monolithic `s3_test` fails; split per step (discovery only), 12 steps pass and 10 fail |
| [apache/iceberg](https://github.com/apache/iceberg) `iceberg-aws` integration (`TestS3FileIO`, `TestS3InputStream`, `TestS3OutputStream`, `TestObjectStoreUtil`, `TestS3RestSigner`) | RustFS via Testcontainers | `ObjectStoreUtil` (image, port, env, wait strategy) | 66/75 pass. Failures: `TestObjectStoreUtil.validateS3ConditionalWrites` (conditional writes), `TestS3RestSigner` 7/7 (signs with region `us-west-2`), and 1 environment-only (`noStorageCredential…` sees the sandbox's ambient `AWS_*` env) |
| [apache/paimon](https://github.com/apache/paimon) `paimon-s3-impl` / `paimon-s3` | MinIO via Testcontainers | `MinioTestContainer` (both copies) | All 21 `S3FileIOTest` fail on the region check. With region checking disabled (scratch build), 20/21 pass; the remaining one is STS |
| [apache/flink](https://github.com/apache/flink) `flink-s3-fs-native`, `-base`, `-hadoop`, `-presto` | SeaweedFS via Testcontainers | `SeaweedFsTestContainer`, `SeaweedFsNativeS3TestContainer` | **native: every IT passes** (HA job/application runs, recoverable writer recovery, CRT client, metrics; 26 tests). base: `SeaweedFsTestContainerTest` 0/6 (region check). With any-region accepted (scratch build): base 5/6 (the AWS SDK v1 MD5-ETag check fails `testPutObject`). `flink-s3-fs-hadoop` `HAJobRun…`/`HAApplicationRun…OnHadoopS3FileSystemITCase` hung in `MiniClusterExtension.afterAll → cancelAllJobs` for >30 min (Flink test logging is off; root cause **unconfirmed**, see "Open leads") |
| [apache/opendal](https://github.com/apache/opendal) core behavior tests, `services-s3` | SeaweedFS (compose) | new `.github/services/s3/candybox_s3/action.yml`; SeaweedFS action disabled | 82 pass / 79 fail. With the SigV4 canonicalization fix and any-region (scratch build): 112 pass / 49 fail, every remaining failure mapped to a sub-issue |
| [apache/arrow](https://github.com/apache/arrow) pyarrow `test_fs.py`, `test_dataset.py`, `parquet/` (`--enable-s3`) | `minio` process from conftest | `s3_server` fixture starts the Candybox container | 78 pass; 32 errors and 2 failures from the stale-ACL-cache bug (s3fs); 2 need real AWS (sandbox network); 2 order-dependent dataset tests pass when run alone |

Fork branches: `predatorray/flink` `candybox-s3-tests` was pushed. The other projects have no fork under `predatorray` yet; this session's GitHub access can't create forks, so their commits are kept as `compat/downstream/patches/<project>.patch`. To publish them: fork the project, then `git am` the patch on a branch `candybox-s3-tests` from the upstream commit named in the patch.

## Gaps (sub-issues), roughly by priority

**Bugs (wrong behavior today)**
1. #237: **Critical / data loss**: unsupported subresources fall through to the base operation. `PUT ?tagging` overwrites objects, `DELETE ?tagging` deletes objects, and `DELETE ?policy` deletes buckets.
2. #238: `x-amz-copy-source` is URL-decoded twice: copying keys that contain `%` hits the wrong source (object_store).
3. #239: The SigV4 canonical request uses the wire encoding: an unencoded `/` in a query or `!'()` in a path gives 403 (OpenDAL, curl).
4. #241: GET `?location` / `?versioning` return 200 for ~5 s after DeleteBucket (stale ACL cache), which breaks s3fs/pyarrow.
5. #246: The multipart ETag differs between CompleteMultipartUpload and HEAD/GET/List.
6. #245: `Content-MD5` / `x-amz-checksum-*` aren't verified on plain uploads, so corrupted bodies are stored, and checksums aren't echoed.
7. #249: SSE headers are silently ignored (SSE-C objects are readable without the key).
8. #253: CRC32C-based ETags: AWS SDK for Java v1 rejects every PutObject because it checks ETag == MD5 (Flink presto/base fixtures).

**Missing features that real clients depend on**
9. #242: Conditional writes (`If-None-Match: *`, `If-Match` on PUT, Complete-MPU, Copy, Delete). Iceberg, object_store, and OpenDAL use them for atomic commits.
10. #243: Conditional GET/HEAD (`If-Match`, `If-None-Match`, `If-(Un)Modified-Since`).
11. #244: Standard object headers (Cache-Control, Content-Disposition, Content-Encoding, Content-Language, Expires) and the `response-*` overrides.
12. #247: In-place CopyObject with `x-amz-metadata-directive: REPLACE`.
13. #248: The ~16 MiB single PUT / UploadPart cap: S3A defaults to 64 MiB parts and Iceberg to 32 MiB.
14. #250: Object tagging.
15. #251: Temporary credentials: session tokens and STS AssumeRole (Paimon).

**Compatibility and usability**
16. #240: An option to accept any SigV4 region. MinIO, SeaweedFS, and RustFS accept any region, and Paimon and Flink fixtures sign with `unused-region`.
17. #252: A single-container dev/test image (`minio server` equivalent) for Testcontainers and CI.

## Not counted as Candybox gaps

- object_store `test_instance_metadata` needs the EC2 metadata mock container (unrelated to S3).
- pyarrow `test_s3_finalize` and `test_s3_real_aws_region_selection` access real AWS public buckets, which are blocked in the test sandbox.
- pyarrow `test_open_dataset_from_fileinfos` fails only when run after other tests: pyarrow recreates parent "directory" markers. It passes alone and wasn't attributable to Candybox.
- Flink hadoop `HadoopS3RecoverableWriter*ITCase` skip without real-AWS secrets, as upstream.
- Iceberg `main` needed environment-only workarounds to build here (Maven Central CDN 404s for freshly released artifacts); no test change.

## Open leads (not filed as gaps yet)

- Flink `flink-s3-fs-hadoop` HA ITCases (S3A) never complete against Candybox with an any-region gateway. The job doesn't finish, and teardown blocks in `cancelAllJobs`. The `flink-s3-fs-native` HA ITCases (AWS SDK v2 client) pass on the same image. Repro: `CANDYBOX_IMAGE=<any-region image> mvn -pl flink-filesystems/flink-s3-fs-base,flink-filesystems/flink-s3-fs-hadoop install` on `predatorray/flink@candybox-s3-tests`. Enable test logging (`log4j2-test.properties`, rootLogger INFO) to find the failing S3A call. Likely suspects: the region, the MD5-ETag check, and the 16 MiB part cap (S3A's 64 MiB default `fs.s3a.multipart.size`).

## How to reproduce a run

```bash
nohup dockerd >/tmp/dockerd.log 2>&1 &                    # cloud containers only
compat/downstream/allinone/build.sh                       # candybox-allinone:ci
# object_store
docker run -d -p 9711:9711 -p 9712:9712 candybox-allinone:ci
until curl -fs :9712/readyz; do sleep 2; done
export AWS_ACCESS_KEY_ID=candybox AWS_SECRET_ACCESS_KEY=candyboxsecret AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9711 s3 mb s3://test-bucket   # + the other CI buckets, see patch
TEST_INTEGRATION=1 AWS_ENDPOINT=http://127.0.0.1:9711 AWS_BUCKET=test-bucket AWS_ALLOW_HTTP=true \
  AWS_COPY_IF_NOT_EXISTS=multipart AWS_CONDITIONAL_PUT=etag AWS_SERVER_SIDE_ENCRYPTION=aws:kms \
  cargo test --features=aws --lib aws::
# Testcontainers projects (Iceberg/Paimon/Flink): just run their tests; the patched fixture starts
#   candybox-allinone:ci (override with CANDYBOX_IMAGE or -Dcandybox.image).
# OpenDAL (core/): OPENDAL_TEST=s3 OPENDAL_S3_BUCKET=test OPENDAL_S3_ENDPOINT=http://127.0.0.1:9711 \
#   OPENDAL_S3_ACCESS_KEY_ID=candybox OPENDAL_S3_SECRET_ACCESS_KEY=candyboxsecret OPENDAL_S3_REGION=us-east-1 \
#   OPENDAL_TEST_CAPABILITY_OVERRIDES=<see patch> cargo test behavior --features tests,services-s3
# pyarrow: pip install pyarrow pytest hypothesis pandas s3fs; apply patches/arrow-pyarrow.patch to the
#   installed pyarrow/tests/conftest.py; pytest --enable-s3 pyarrow/tests/test_fs.py -k s3
```

When a sub-issue is fixed, re-run the downstream tests named in it and update the table above. Keep `compat/s3-tests/README.md`'s supported scope in sync, per `AGENTS.md`.
