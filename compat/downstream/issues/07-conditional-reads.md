[s3] Support conditional GET/HEAD: If-Match, If-None-Match, If-Modified-Since, If-Unmodified-Since

## Problem

GetObject and HeadObject ignore the RFC 7232 preconditions, and always return 200 with the body. `compat/s3-tests/README.md` lists this as unsupported, but downstream libraries depend on it for cache validation and for consistent multi-request reads (pinning an ETag across ranged GETs):

| Header | Expected |
|---|---|
| `If-Match: "<etag>"` mismatch | 412 PreconditionFailed |
| `If-None-Match: "<etag>"` match | 304 Not Modified (no body; ETag/Last-Modified headers present) |
| `If-Modified-Since: <date>` not modified | 304 |
| `If-Unmodified-Since: <date>` modified after | 412 |

The RFC precedence rules apply: If-Match beats If-Unmodified-Since, and If-None-Match beats If-Modified-Since. S3 specifics: if `If-Match` is true and `If-Unmodified-Since` is false, the response is 200, and if `If-None-Match` is false and `If-Modified-Since` is true, the response is 304. Last-Modified compares at one-second precision (HTTP-date).

Failing downstream tests:
- **Apache Arrow object_store** `get_opts`, inside `aws::tests::s3_test`: `with_if_unmodified_since(last_modified - 10h)` expects `Precondition`, but got Ok. It also exercises if_match and if_none_match on GET and HEAD.
- **Apache OpenDAL** S3 behavior: `test_read_with_if_match`, `test_read_with_if_none_match`, `test_read_with_if_modified_since`, `test_read_with_if_unmodified_since`, the same four `test_reader_with_*`, and the four `test_stat_with_*`.
- object_store's ranged reads send `If-Match` to stay consistent. Without it, a concurrent overwrite mixes bytes from two versions undetected.

## Proposed fix

- In `S3Handler.getObject`/`headObject` (`candybox-s3-gateway/.../s3/S3Handler.java`), evaluate the preconditions against the metadata the read already fetches (ETag from `Etag.of(info.crc32c())`, or the multipart form; `createdAtMillis` as Last-Modified) before streaming the body.
- For a ranged GET that has to span multiple backend reads, make sure the read is pinned to one locator version, so `If-Match` really guarantees consistency.
- 304 responses must carry ETag and Last-Modified and no body. 412 uses the XML error body (`PreconditionFailed`, with Condition `If-Match`/`If-Unmodified-Since`).

## Tests / acceptance

- Handler tests covering each header and the precedence combinations, for GET, HEAD, and ranged GET.
- Downstream: object_store `get_opts`, and the OpenDAL read/stat precondition tests listed above.
- Update `compat/s3-tests/README.md`: the "Conditional GET" row moves to supported once ceph/s3-tests `test_get_object_if*` / `test_head_object_if*` pass. Recalibrate the allowlist.
