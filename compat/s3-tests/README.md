# S3 compatibility tests (ceph/s3-tests)

This harness runs [`ceph/s3-tests`](https://github.com/ceph/s3-tests) against the
Candybox S3 gateway (`candybox-s3-gateway`). The checked-in allowlist defines a
regression-tested subset of S3 behavior, not full AWS S3 compatibility.

The suite is **not** vendored. `run.sh` clones it on demand, checks out
`S3TESTS_REF`, and creates a reusable virtualenv under `.work/` (git-ignored).
Rendered configuration and calibration output also live there. Calibration
rewrites the tracked `allowlist.txt` and `badge.json` beside this README.

## Supported scope

The [CI Compose stack](docker-compose.ci.yml) enables **SigV4 authentication and
S3 ACL enforcement**, using the accounts in
[gateway-credentials.properties](gateway-credentials.properties) and
[s3tests.conf.in](s3tests.conf.in). Tests include signed and anonymous requests;
ACLs determine which anonymous and cross-account operations are allowed.
The gateway supports path-style addressing only.

| Implemented scope (individual edge cases may still fail) | Unsupported scope |
|---|---|
| Bucket create / head / delete, ownership-scoped ListBuckets | Object versioning |
| ListObjects v1/v2 with prefix, delimiter, pagination and start-after (v2) | Bucket policy / public-access block |
| Object PUT / GET / HEAD / DELETE, multi-object delete; single PUT and upload part bodies up to `s3.max-object-bytes` (5 GiB), streamed when larger than one node frame (see below) | Conditional delete by `LastModifiedTime` / `Size` (directory buckets) |
| Conditional GET / HEAD (`If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`) | |
| Conditional writes: `If-Match` / `If-None-Match` on PutObject, CompleteMultipartUpload, CopyObject (destination) and DeleteObject; per-object `<ETag>` in DeleteObjects; `x-amz-copy-source-if-*` on CopyObject and UploadPartCopy | |
| Single-range GET, including open-ended and suffix ranges | Bucket tagging, lifecycle, CORS, server-side encryption |
| Object tagging: Get/Put/DeleteObjectTagging; `x-amz-tagging` on PutObject and CreateMultipartUpload; `x-amz-tagging-directive` on CopyObject; `x-amz-tagging-count` on GET / HEAD (see below) | Tag conditions in bucket policies, versioned tagging (`?tagging&versionId=`) |
| Multipart create / upload part / complete / abort / list uploads / list parts | POST object (browser form upload) |
| Same-bucket CopyObject and UploadPartCopy (including source ranges) | Cross-bucket CopyObject / UploadPartCopy |
| `x-amz-meta-*` user metadata; stored `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`; GET/HEAD `response-*` overrides; MD5-based ETags (see below) | GetObjectAttributes, `x-amz-website-redirect-location` |
| Upload integrity: `Content-MD5` verified on every request body; `x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}` verified and echoed on PutObject / UploadPart | Stored checksums on GET / HEAD (`x-amz-checksum-mode`), multipart `Checksum*` fields (see below) |
| SigV4 header/presigned authentication, canned/grant ACLs and cross-account access | Object Lock / retention / legal hold, inventory / replication |
| Temporary credentials (opt-in `s3.sts.enabled`): STS `AssumeRole` / `GetSessionToken` on `POST /`, `x-amz-security-token` on header-signed, streamed and presigned requests | STS session policies, role mappings, `AssumeRoleWithWebIdentity` / SAML, `GetCallerIdentity` |

SigV4 verification canonicalizes the request path and query from their decoded
values (AWS `UriEncode`), so a client that sends a less-encoded wire form, such as
a raw `/` in a listing `prefix` or raw `!'()` in a key, verifies the same as one
that percent-encodes everything. Routing reads the same parameters that are
signed, so `;` is an ordinary query character rather than a separator. The
gateway returns 400 `InvalidArgument` for a request URI that contains a `#`, a raw
non-ASCII or control character (percent-encode it), a query parameter with an
empty name, or a malformed percent-escape in the query string or in a signed
request's path. As on AWS, a client that signs the path without `UriEncode`-ing it
(for example `curl --aws-sigv4` with a key containing `=`, `(` or `+`) gets
`SignatureDoesNotMatch`. ceph/s3-tests uses botocore,
which already sends fully encoded URIs, so the allowlist does not exercise these
wire forms; the gateway unit tests do.

Temporary credentials are off in the CI stack and are not exercised by ceph/s3-tests
(its STS tests need IAM roles and policies and are not in the allowlist). They are covered by the gateway unit tests
(`S3StsTest`, `S3StsServerTest`, `S3SessionTokensTest`) and by `AwsSdkV1StsIT`, which runs the
Apache Paimon MinIO fixture's flow: the AWS SDK v1 STS client calls `AssumeRole` on the S3
endpoint, then an S3 client signs header and presigned requests with the session credentials. A
session acts as its caller's own principal; session policies (`Policy`, `PolicyArns`) are
rejected rather than ignored. STS requests, like S3 requests, must be signed for the gateway's
region (`s3.region`) unless `s3.auth.any-region` is set (see below). See
[OPERATIONS.md](../../OPERATIONS.md#s3-temporary-credentials-sts) for configuration, revocation and
key rotation.

By default, as on AWS, a signed request whose credential scope names a region
other than `s3.region` gets 400 `AuthorizationHeaderMalformed`. Setting
`s3.auth.any-region=true` (env `CANDYBOX_S3_AUTH_ANY_REGION`) accepts any scope
region, as MinIO, SeaweedFS and RustFS do. Header, presigned and signed-streaming
requests, and STS requests, are still verified with the scope's own region and
service (`s3`, or `sts` on the STS endpoint). The CI
stack keeps the strict default, so the suite does not exercise this option; the
gateway unit tests do.

In every mode, as on AWS, the credential-scope date must be the UTC date of
`x-amz-date` / `X-Amz-Date`: a mismatch gets 400 `AuthorizationHeaderMalformed`
(header-signed and signed-streaming requests), 400
`AuthorizationQueryParametersError` (presigned URLs) or `SignatureDoesNotMatch`
(STS endpoint). The timestamp must be ISO-8601 basic UTC with in-range fields;
anything else (an RFC 1123 `Date`, `T240000Z`) gets 400 `InvalidRequest`. The
suite's clients always sign consistently, so these checks are covered by the
gateway unit tests rather than the suite.

A PutObject or UploadPart body larger than one node frame (16 MiB by default) is
streamed to the key's owner in 4 MiB appends while the gateway verifies it, and the
object or part is published only after the whole body passed every check, so the
size limit for a single PUT or part is `s3.max-object-bytes` (default 5 GiB), as on
AWS. Two restrictions apply only to such large bodies: a signed request must send
`x-amz-content-sha256` (`400 InvalidRequest` otherwise; the AWS SDKs always send
it), and an `aws-chunked` checksum trailer must be declared in `x-amz-trailer`. An
upload in flight when its partition changes owner fails with `503`, and nodes must
be upgraded before the gateway (an older node refuses streamed uploads, which the
gateway reports as `503`). A gateway streams at most `s3.streamed-uploads.max`
(default 64) such bodies at once, each on its own thread; one more gets
`503 SlowDown` before its body is read. The
suite's objects and parts fit in one frame, so streaming is covered by the gateway
unit tests and the `S3StreamedUploadIT` integration test (a 100 MiB PUT and a
64 MiB part), not by the allowlist.

Same-bucket UploadPartCopy buffers and rewrites bytes; it does not have the
zero-copy guarantee of CopyObject. Both decode `x-amz-copy-source` exactly once,
so source keys containing `%`, `+`, spaces or non-ASCII characters resolve to the
stored key. Objects are not versioned, so a source `?versionId=null` names the
live object and any other source `?versionId=` returns `501 NotImplemented`.

Object tags follow S3's limits: at most 10 tags, unique keys of 1–128 and values
of up to 256 characters. Any violation, including more than 10 tags, is
`400 InvalidTag` (as on Ceph RGW and in ceph/s3-tests; AWS documents
`BadRequest` for too many tags), and a malformed PutObjectTagging body is
`400 MalformedXML`. Tags are returned sorted by key. PutObjectTagging replaces
the whole set and DeleteObjectTagging (204) removes it; neither changes the
object's ETag or `Last-Modified`. An overwrite drops the tags unless it carries
its own `x-amz-tagging`. GetObjectTagging needs bucket `READ`, or the object's
ownership or an object `READ_ACP` grant. As in AWS's ACL mapping, an object
`READ` grant (for example `public-read`) opens GetObject but not the tags; Put/DeleteObjectTagging need bucket `WRITE`, like
PutObject. CopyObject keeps the source's tags by default
(`x-amz-tagging-directive: COPY`, independent of the metadata directive); with
`REPLACE` the copy takes the request's `x-amz-tagging` (none clears them).
Replacing only the tags does not make a copy onto its own source legal. A
multipart upload's tags are given on CreateMultipartUpload and applied at
completion. Bucket tagging (`/bucket?tagging`) and tagging a specific version
remain `501 NotImplemented`.

CopyObject keeps the source's `Content-Type` and `x-amz-meta-*` by default
(`x-amz-metadata-directive: COPY`). With `REPLACE`, the copy takes the request's
`Content-Type` (default `application/octet-stream`) and `x-amz-meta-*` instead,
and still shares the source's bytes. A `REPLACE` copy onto its own source
updates that object's metadata in place. As with every CopyObject (and as on
AWS), the result belongs to the requester and gets the request's ACL (private
unless `x-amz-acl` is sent), so an in-place update by another account takes
ownership. A self-copy without `REPLACE` returns `400 InvalidRequest`, and any
other directive value returns `400 InvalidArgument`. Nodes
must be upgraded before the gateway serves `REPLACE`; an older node rejects it
rather than keeping the old metadata.

The standard object headers `Cache-Control`, `Content-Disposition`,
`Content-Encoding`, `Content-Language` and `Expires` are stored when sent on
PutObject (header-signed or presigned) or CreateMultipartUpload (applied at
completion), and returned on GET and HEAD. Values are kept verbatim (`Expires` is
not reparsed). `aws-chunked`, the streaming-upload framing, is dropped from
`Content-Encoding`. CopyObject keeps the source's headers with `COPY` and takes
the request's (possibly none) with `REPLACE`. Together they are limited to 8 KiB
(`400 MetadataTooLarge`).
`x-amz-website-redirect-location` is not stored. GetObject and HeadObject honour
`response-content-type`, `response-content-language`, `response-expires`,
`response-cache-control`, `response-content-disposition` and
`response-content-encoding`, which replace the corresponding response header
without changing the object; a value with a control character (such as CR or
LF) is `400 InvalidArgument`. As on AWS, an unsigned (anonymous) request that uses
them gets `400 InvalidRequest` when the gateway verifies signatures; with
authentication disabled every request is anonymous and they are honoured. Nodes
must be upgraded before gateways: an older node rejects writes carrying these
headers (and every `REPLACE` copy) and serves objects without them.

ETags are MD5-based and stored with the object, as on AWS (without SSE): a
single PUT returns the hex MD5 of the body, UploadPart and UploadPartCopy return
the part's MD5, and a multipart upload of N parts (N = 1 included) is
`"<MD5 of the concatenated binary part MD5s>-N"`. CompleteMultipartUpload, HEAD,
GET, ListObjects and CopyObject report the stored value. Two differences remain:
CopyObject is zero-copy, so a copy of a multipart source keeps the source's `-N`
ETag (AWS computes a fresh one); and an object or in-flight part written before
MD5 ETags were stored keeps the older CRC32C form (`"<24 zeros><crc32c>"`, or
`"<crc-of-part-crcs>-N"` for N > 1 parts), which is not an MD5. Such a
single-part legacy object (including a one-part multipart object, shown without
`-1`) still fails a client-side MD5 check such as AWS SDK v1's full `getObject`.
CopyObject, even onto itself with `x-amz-metadata-directive: REPLACE`, keeps the
legacy ETag because it does not reread the bytes; only a new PUT (or multipart
upload) of the object gives it an MD5 ETag. A CompleteMultipartUpload part may be
named by its MD5 ETag or, for a part uploaded through an older gateway, by its
CRC32C-form ETag.

GetObject and HeadObject evaluate the RFC 9110 preconditions against the ETag and
`Last-Modified` they return. `If-Match` (an ETag list or `*`, strong comparison) and
`If-Unmodified-Since` return `412 PreconditionFailed` with a `<Condition>` element;
`If-None-Match` (weak comparison) and `If-Modified-Since` return `304 Not Modified`
with `ETag` and `Last-Modified` but no body. `If-Match` takes precedence over
`If-Unmodified-Since` and `If-None-Match` over `If-Modified-Since`, so `If-Match`
true with `If-Unmodified-Since` false is 200 and `If-None-Match` false with
`If-Modified-Since` true is 304, as on S3. A failed `If-Match`/`If-Unmodified-Since`
wins over a 304. Preconditions are evaluated before `Range`, so they apply to ranged
GETs and take precedence over `416 InvalidRange`. Dates compare at one-second
precision; an invalid or repeated date header is ignored. A missing object is still
`404 NoSuchKey`. A ranged GET whose body spans several node frames checks every
frame against the same content (CRC32C and length) the preconditions passed on,
and closes the connection rather than mix in bytes of a concurrent overwrite. This is
a content check, not a pin to one stored object version. The suite revision has no
`test_head_object_if*` tests, so HEAD is covered by the gateway unit tests only.

Conditional writes are evaluated by the key's partition owner against the live
object, atomically with the write, so concurrent writers through different
gateways cannot both pass a check. A failed check returns `412 PreconditionFailed`
("At least one of the pre-conditions you specified did not hold") and writes
nothing; a failed CompleteMultipartUpload leaves the upload open.
`If-Match` (including `*`) against a missing key returns `404 NoSuchKey` on
PutObject and CompleteMultipartUpload, as AWS documents and ceph s3-tests
assert. On DeleteObject it returns `412 PreconditionFailed`, and DeleteObjects
reports a per-key `PreconditionFailed` error. That follows AWS's documentation
for general purpose buckets and the OpenDAL behavior tests. It deliberately
diverges from Ceph RGW: ceph s3-tests `test_delete_object_if_match` expects `204`
there and is expected to fail. `test_delete_objects_if_match` passes only because,
for a missing key, it checks just the DeleteObjects HTTP status (`200`), not the
per-key result. `412` for `If-Match` against a missing CopyObject destination is
a chosen behavior (OpenDAL expects it), not verified against AWS. ETags compare
in the form the object carries: its stored MD5 ETag (`"<md5>"`, or `"<md5>-N"`
including `-1`), or, for an object written before MD5 ETags were stored, the
CRC32C form described above, where `If-Match` is only a 32-bit content check (a
different object with the same CRC32C would match). An MD5 tag never matches a
legacy object and a CRC-form tag never matches an object with a stored MD5
ETag. An entity tag the gateway could not have produced never matches. `If-Match` uses strong comparison (a weak
`W/` tag never matches) and `If-None-Match` weak comparison.
`x-amz-copy-source-if-modified-since` and `-if-unmodified-since` compare at whole
seconds, and an unparseable date is ignored. Reads and writes share one rule set
(`S3Preconditions`): dates are accepted in all three RFC 9110 forms (IMF-fixdate,
RFC 850 and asctime, without checking the weekday), and entity-tag hex digits
compare case-insensitively. Unlike AWS, an ETag-valued
condition does not additionally require read permission on the object, so a
caller with only write access can learn whether a guessed ETag matches. Because
the check and commit share the owner's write lock, the gateway never returns
`409 ConditionalRequestConflict`. As on AWS, an ambiguous failure (a timeout or
503 after the write may have committed) followed by an SDK retry of an
`If-None-Match: *` write or completion can return `412` even though the first
attempt won. Create-only commit protocols should re-read the object to resolve
it. These claims rest on gateway, node and integration tests, and on the
conditional-write tests in the recorded calibration below.

A request carrying an S3 subresource query parameter that the gateway does not
implement (for example bucket `?tagging`, `?retention`, `?legal-hold`, `?policy`,
`?lifecycle`, `?cors`, a `?versionId` other than `null`, or a `?partNumber`
other than 1 without `?uploadId` on GET/HEAD) returns `501 NotImplemented`. It never falls
through to the plain object or bucket operation. The only compatibility stubs
are explicit GET routes: `?location` returns the configured region,
`?versioning` returns an empty (never enabled) configuration, and `?versions`
lists the live objects with `VersionId` `null`. Because objects are unversioned,
`versionId=null` on an object GET, HEAD or DELETE, or in `x-amz-copy-source`,
addresses the live object.
The gateway does not serve individual parts, so GET/HEAD `?partNumber=1`
(without `uploadId`) returns the whole object without `x-amz-mp-parts-count`.
Multipart downloaders that start with part 1, such as the AWS SDK for Java v2
multipart client, treat it as a one-part object. For an object stored as N > 1
parts, that response still carries the object's `-N` multipart ETag.
Stubs are not feature support: an isolated passing test does not establish it.

Upload integrity checks run over the decoded body before anything is stored. A
`Content-MD5` header is verified on every request body (400 `InvalidDigest` when
malformed, 400 `BadDigest` on mismatch). PutObject and UploadPart also verify one
`x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}` value, sent as a header or
as an `aws-chunked` trailer, and echo that verified value in the response
(400 `BadDigest` on mismatch). As on AWS, 400 `InvalidRequest` is returned for a
malformed value, more than one checksum, an `x-amz-sdk-checksum-algorithm` that
names a different algorithm than the checksum sent, and an algorithm declared by
`x-amz-sdk-checksum-algorithm` or `x-amz-trailer` without the matching checksum
value. A part's `<ChecksumCRC32C>` in a CompleteMultipartUpload body must match
the part's recorded CRC32C (400 `InvalidPart` otherwise).

Checksum support is partial; the rest is tracked in
[#261](https://github.com/predatorray/candybox/issues/261). Checksums are not stored with objects, so these are
not implemented: GET and HEAD ignore `x-amz-checksum-mode`; CompleteMultipartUpload
and ListParts return no `Checksum*` fields, and a full-object checksum header on
CompleteMultipartUpload is ignored; per-part checksums other than
`<ChecksumCRC32C>` in a CompleteMultipartUpload body are not verified;
`x-amz-checksum-*` headers on requests other than PutObject and UploadPart (for
example DeleteObjects) are not verified. The downstream checksum tests (Apache
Arrow object_store `signed_url_with_signed_checksum_header_is_enforced` and the
OpenDAL checksum tests, including the multipart ones) have not been run against
the gateway.

**Server-side encryption requests are rejected, not ignored.** The gateway does not
encrypt data at rest, so it stores nothing for a request that asks for SSE: an
`x-amz-server-side-encryption` (`AES256`, `aws:kms`, `aws:kms:dsse`) or
`x-amz-server-side-encryption-aws-kms-key-id` / `-context` / `-bucket-key-enabled`
header on PutObject, CopyObject or CreateMultipartUpload returns `501 NotImplemented`.
An unknown algorithm, or KMS parameters without `x-amz-server-side-encryption: aws:kms`,
returns `400 InvalidArgument`, and `-bucket-key-enabled: false` on its own is ignored. SSE-C headers
(`x-amz-server-side-encryption-customer-*`, and `x-amz-copy-source-server-side-encryption-customer-*`
on copies) return `400 InvalidArgument` on PUT, GET, HEAD, CopyObject and the
multipart write operations. Responses never carry `x-amz-server-side-encryption`.
This is rejection only. SSE-S3, SSE-KMS and SSE-C remain unimplemented, and bucket
default encryption (`?encryption`) is not supported. Clients configured to send SSE
headers now fail on writes. See the upgrade note in [OPERATIONS.md](../../OPERATIONS.md).

**ListBuckets is ownership-scoped when ACL enforcement is enabled:** it returns
only buckets the caller owns, not buckets merely granted READ.

`GET ?location` and `GET ?versioning` return canned documents, but only for an
existing bucket. These routes return `404 NoSuchBucket` for a missing or
just-deleted bucket: HEAD, listings, `?location`, `?versioning`, `?versions`,
`?uploads`, `?acl` and multi-object delete. Each gateway caches bucket ACLs for
5 s and drops its own entry when it creates, deletes or re-ACLs a bucket. A
lookup already in flight during that change is not cached, and nodes answer the
gateway's ACL lookups uncached. So later requests through the same gateway see
the change. The exception is a lagging ZooKeeper read, which can be cached for up
to 5 s. With several gateway
replicas, a bucket deleted, re-created or re-ACLed through one replica can be
authorized against the old ACL on another for up to 5 s.

## Running

Use a disposable cluster: the suite creates and deletes buckets and objects.
The runner host needs `python3` with `venv`, `git`, and network access to fetch
the suite and install its requirements. CI uses Python 3.12. The local example
also needs Docker Compose and the AWS CLI for the signed readiness probe.

| Stack | Brings up | Use |
|---|---|---|
| [`docker-compose.yml`](../../docker-compose.yml) | ZooKeeper, 3 bookies, 3 nodes, gateway and admin API/dashboard from `zetaplusae/candybox:latest` | Demo stack; S3 auth is disabled by default, so it does not reproduce the authenticated gate |
| [`docker-compose.ci.yml`](docker-compose.ci.yml) | ZooKeeper, 3 bookies, 1 node and an authenticated gateway built from local source | Compatibility gate and recommended local setup |
| Standalone image (`docker build --target standalone`) | ZooKeeper, 1 in-process bookie, 1 node and an authenticated gateway in one container | Optional quick target; see [below](#against-the-standalone-image). Not the gate |

Both expose S3 on port 9711, so run only one at a time. The image publishing
workflow now builds both `linux/amd64` and `linux/arm64`; published Candybox images
are no longer described as amd64-only. The CI stack builds Candybox for the local
architecture; upstream images may still need emulation on an arm64 host.

Run these commands from the repository root in Bash:

```bash
# Build from the checkout and start the stack. Avoid --wait: bk-init is a one-shot job.
docker compose -f compat/s3-tests/docker-compose.ci.yml build
docker compose -f compat/s3-tests/docker-compose.ci.yml up -d

# Probe the full gateway -> node -> bookies path using the configured test account.
# An unsigned bucket PUT returns 403 with auth enabled; waiting for 200 would never finish.
(
  export AWS_ACCESS_KEY_ID=candybox AWS_SECRET_ACCESS_KEY=candybox
  export AWS_DEFAULT_REGION=us-east-1 AWS_PAGER=""
  unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  bucket="compat-preflight-$(date +%s)-$$"
  for attempt in {1..60}; do
    if aws --endpoint-url http://127.0.0.1:9711 s3api create-bucket \
        --bucket "$bucket" >/dev/null 2>&1; then
      aws --endpoint-url http://127.0.0.1:9711 s3api delete-bucket --bucket "$bucket"
      exit $?
    fi
    sleep 5
  done
  echo "Gateway did not become ready; inspect docker compose logs." >&2
  exit 1
) && compat/s3-tests/run.sh

# Tear down (-v also removes any attached non-external volumes).
docker compose -f compat/s3-tests/docker-compose.ci.yml down -v
```

### Against the standalone image

The single-container dev/test image (see `OPERATIONS.md`, "Standalone dev/test
mode") can also be the target. Mount this directory's credentials file so the
suite's accounts exist, and wait for the container's health check:

```bash
docker build --target standalone -t candybox:standalone .
docker run -d --name candybox-s3tests -p 9711:9711 \
  -v "$PWD/compat/s3-tests/gateway-credentials.properties:/etc/candybox/creds.properties:ro" \
  -e CANDYBOX_AUTH_CREDENTIALS_FILE=/etc/candybox/creds.properties \
  candybox:standalone
until [ "$(docker inspect -f '{{.State.Health.Status}}' candybox-s3tests)" = healthy ]; do sleep 1; done
compat/s3-tests/run.sh
docker rm -f candybox-s3tests
```

The gate and the recorded calibration use only `docker-compose.ci.yml`. The
standalone image uses one bookie (ledger quorum 1/1/1) and throwaway storage, so
its results are not calibration evidence, and CI does not run the suite against it.

The checked-in allowlist is already calibrated: a normal first run should run
the gate, not overwrite it. To investigate the full suite or deliberately
refresh the contract, use the modes below.

### Modes

| Command | Behavior |
|---|---|
| `compat/s3-tests/run.sh` | Runs `allowlist.txt`; a pytest failure produces a non-zero exit. |
| `compat/s3-tests/run.sh --all` | Runs `TEST_PATH` in report-only mode; pytest failures do not make the runner fail. |
| `compat/s3-tests/run.sh --calibrate` | Runs `TEST_PATH`, records passing node IDs in `allowlist.txt`, and writes `badge.json`; pytest failures are tolerated. |
| `compat/s3-tests/run.sh -k test_bucket_list_empty` | Filters the allowlist with pytest `-k`. |
| `compat/s3-tests/run.sh --all -k test_bucket_list_empty` | Filters the full suite, including tests outside the allowlist. |

### Environment overrides

| Variable | Default | Purpose |
|---|---|---|
| `S3_ENDPOINT` | `http://127.0.0.1:9711` | Use `http://<IPv4>:<port>` for path-style requests. `localhost` is rewritten to `127.0.0.1`. The template sets `is_secure = False`; an HTTPS URL does not enable TLS. |
| `S3TESTS_REF` | `master` | Suite ref to check out. Set an explicit commit for a repeatable suite revision; the runner does not read the pin from the allowlist. |
| `S3TESTS_REPO` | `https://github.com/ceph/s3-tests.git` | Clone URL used when `.work/s3-tests` does not exist. |
| `TEST_PATH` | `s3tests/functional/test_s3.py` | Suite path for `--all` / `--calibrate`; the gate uses node IDs from the allowlist. |
| `PYTEST_ARGS` | _(empty)_ | Extra whitespace-separated pytest arguments. |

The virtualenv is reused across runs. If a suite revision changes dependencies,
remove `.work/venv` to force dependency installation on the next run.

## The allowlist as a contract

[allowlist.txt](allowlist.txt) is the authoritative expected pass set. It is
**calibrated**, not a provisional seed. Do not shrink it to hide regressions.
Before accepting a calibration, inspect `.work/calibrate.out` for collection,
fixture and teardown errors, and review every removed test against the previous
allowlist. Do not use `-k` or other test-selection filters when producing a full
calibration: the runner would replace the contract with only the selected passes.

To use the suite revision recorded by the current artifact:

```bash
S3TESTS_REF=5522d1c compat/s3-tests/run.sh
# Deliberate recalibration after reviewing code/suite changes:
S3TESTS_REF=5522d1c compat/s3-tests/run.sh --calibrate
git diff -- compat/s3-tests/allowlist.txt compat/s3-tests/badge.json
```

### Recorded calibration

The checked-in header records **2026-12-10T03:43:45Z**, suite ref
`5522d1c`, and endpoint `http://127.0.0.1:9711` (the CI Compose stack with
SigV4 and ACLs enabled). That full run collected 838 tests:
224 passed, 520 failed, 94 skipped, with no collection or fixture errors. There
are **224** test node IDs in `allowlist.txt`; [badge.json](badge.json) records
**26% (224/838)** (integer percentage rounded down). Upstream `master`
(`5b39871` at the time) differs from `5522d1c` only in its README, so this is
also the result for the suite's current tests.

**Changes from the 2026-12-08T00:56:03Z calibration (same suite revision).**
None: the same 224 tests pass, and nothing was added or removed. This run
covers `main` with everything merged since that calibration: temporary
credentials (#251), `s3.auth.any-region` (#240), the standalone image (#252),
the credential-scope date check (#277), streamed uploads off the worker threads
(#276), and large PUT/part bytes written outside the partition write lock
(#275). ceph/s3-tests does not exercise those features, as described above;
the gateway unit and integration tests are their evidence.

**Changes in the 2026-12-08T00:56:03Z calibration, compared with the
2026-12-05T02:18:02Z one (same suite revision).**
Nothing was removed. Eleven object tagging tests were added; they pass because
Get/Put/DeleteObjectTagging, `x-amz-tagging` on PutObject and
CreateMultipartUpload, and `x-amz-tagging-count` are implemented (#250):
- `test_get_obj_tagging`, `test_get_obj_head_tagging`
- `test_put_max_tags`, `test_put_excess_tags`, `test_put_max_kvsize_tags`,
  `test_put_excess_key_tags`, `test_put_excess_val_tags`
- `test_put_modify_tags`, `test_put_delete_tags`
- `test_put_obj_with_tags`, `test_set_multipart_tagging`

The remaining tagging tests still fail for unrelated missing features: bucket
tagging (`test_set_bucket_tagging`), bucket policies (`test_*_tags_*_public`,
`test_bucket_policy_*_tag*`), POST object and lifecycle.

**Changes in the 2026-12-05T02:18:02Z calibration, compared with the
2026-12-02T17:14:38Z one (same suite revision).**
Nothing was removed. Four tests were added; they pass because the standard
object headers are stored and returned and GetObject honours `response-*`
overrides (#244):
- `test_object_write_cache_control`
- `test_object_write_expires`
- `test_object_content_encoding_aws_chunked`
- `test_object_raw_response_headers`

**Changes in the 2026-12-02T17:14:38Z calibration, compared with the
2026-12-02T12:28:47Z one (same suite revision).**
Nothing was removed. Four conditional GET tests were added; they pass because
GetObject evaluates `If-Match`, `If-None-Match`, `If-Modified-Since` and
`If-Unmodified-Since` (#243):
- `test_get_object_ifmatch_failed`
- `test_get_object_ifnonematch_good`
- `test_get_object_ifmodifiedsince_failed`
- `test_get_object_ifunmodifiedsince_good`

**Changes in the 2026-12-02T12:28:47Z calibration, compared with the
2026-11-30T20:07:58Z one (same suite revision).**
Nothing was removed. Thirteen tests were added. This is the first calibration
since conditional writes (#242), MD5 ETags (#253) and CopyObject metadata
replacement (#247):
- MD5 ETags: `test_object_write_check_etag`
- Conditional writes: `test_put_object_if_match`,
  `test_put_object_ifmatch_failed`, `test_put_object_ifmatch_nonexisted_failed`,
  `test_put_object_ifnonmatch_failed`,
  `test_put_object_ifnonmatch_overwrite_existed_failed`,
  `test_multipart_put_object_if_match`, `test_delete_objects_if_match`,
  `test_copy_object_ifmatch_failed`, `test_copy_object_ifnonematch_good`
- `x-amz-metadata-directive`: `test_object_copy_replacing_metadata`,
  `test_object_copy_to_itself`, `test_object_copy_to_itself_with_metadata`

**Changes in the 2026-11-30T20:07:58Z calibration, compared with the
2026-11-30T06:00:45Z one (same suite revision).**

Removed: 14 SSE tests that passed only because the gateway ignored SSE request
headers and stored plaintext. They now get `501 NotImplemented` (SSE-S3 / SSE-KMS)
or `400 InvalidArgument` (SSE-C):
- `test_encrypted_transfer_{1b,1kb,13b,1MB}`
- `test_encryption_sse_c_multipart_upload`
- `test_encryption_sse_c_unaligned_multipart_upload`
- `test_sse_kms_present`
- `test_sse_kms_transfer_{1b,1kb,13b,1MB}`
- `test_sse_kms_multipart_upload`
- `test_sse_kms_multipart_invalid_chunks_{1,2}`

Added: 12 tests that expect an SSE request to be rejected. They are not evidence
of SSE support:
- `test_encryption_key_no_sse_c`
- `test_encryption_sse_c_invalid_md5`
- `test_encryption_sse_c_no_key`
- `test_encryption_sse_c_no_md5`
- `test_encryption_sse_c_multipart_invalid_chunks_{1,2}`
- `test_put_obj_enc_conflict_bad_enc_kms`
- `test_put_obj_enc_conflict_c_kms`
- `test_put_obj_enc_conflict_c_s3`
- `test_put_obj_enc_conflict_s3_kms`
- `test_sse_kms_no_key`
- `test_sse_kms_not_declared`

Also added: `test_bucket_create_delete` and `test_object_delete_key_bucket_gone`.
Both use only supported bucket and object operations.

That calibration had removed seven tagging and Object Lock tests. They passed only
because unimplemented `?tagging`, `?retention` and `?legal-hold` PUTs overwrote the
object, and they now get `501 NotImplemented`. They are still excluded.

These are recorded artifacts, not a live measurement of later gateway revisions
or upstream `master`. The allowlist does not retain failed/skipped test results,
fixture errors, or the gateway source revision/topology; a current
failure-family breakdown requires the run log or a new full calibration.

### The compatibility badge

`--calibrate` writes a [Shields endpoint](https://shields.io/badges/endpoint-badge)
payload to `badge.json`. The top-level README badge reads it from `main`.
Review and commit **both** `allowlist.txt` and `badge.json` after a local calibration.
The badge is a recorded full-suite pass ratio, not the status of the latest gate.

## In CI

[`.github/workflows/s3-compat.yml`](../../.github/workflows/s3-compat.yml) runs on
pushes and PRs targeting **`main` or `release/**`**, without a path filter. It
builds `candybox:ci` from the checkout, starts the CI stack, performs a signed
readiness probe, runs the suite, and writes a job summary and sticky PR comment.
It currently uses the runner's default `S3TESTS_REF=master`, not the historical
SHA in the allowlist header.

- The current calibrated allowlist makes this a regression gate. The workflow
  retains a report-only fallback if an allowlist contains `PROVISIONAL SEED`.
- For manual calibration, select **Actions → S3 compatibility → Run workflow →
  calibrate = true**. This mode records results without gating on pytest failures.
  Review the run log and download the `allowlist.txt` artifact before committing.
  The workflow currently uploads **only the allowlist**, not `badge.json`; obtain
  the matching badge from a local calibration or reconstruct its payload from
  that same run's passed/collected counts using the calculation in `run.sh`.

The separate [`standalone-image.yml`](../../.github/workflows/standalone-image.yml)
workflow only smoke-tests the single-container image (health check, unprivileged
user, signed bucket and object calls). It does not run this suite.
