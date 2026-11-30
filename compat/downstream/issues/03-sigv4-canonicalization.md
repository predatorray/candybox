[s3] SigV4 canonical request uses the wire encoding; clients that send unencoded reserved characters get SignatureDoesNotMatch

## Problem

`SigV4.canonicalRequestHash` (`candybox-s3-gateway/.../s3/SigV4.java`) builds its inputs like this:

- the canonical URI from `canonicalUri(rawPath)`, which returns the raw request path **as it appeared on the wire**;
- the canonical query string from `rawQueryParams(uri)`, which also keeps names and values exactly as sent, still in their wire encoding.

The AWS SigV4 spec defines the canonical URI and query as `UriEncode()` of the *decoded* values. Only the unreserved set `A-Z a-z 0-9 - . _ ~` stays literal. In the path, `/` is kept as the segment separator. In query names and values, everything else, `/` included, is `%XX` with uppercase hex. Clients canonicalize that way but are free to put less-encoded forms on the wire, so Candybox computes a different string-to-sign:

- **Apache OpenDAL** (reqsign) sends `GET /test?list-type=2&prefix=a/b/&delimiter=/` with a raw `/`. Every listing fails with 403 SignatureDoesNotMatch. In OpenDAL's S3 behavior suite this alone fails ~30 tests: all `test_list_*`, `test_create_dir*`, `test_stat_dir`, `test_remove_all*`, and `test_check`.
- OpenDAL sends keys with `!'()` unencoded in the path (`PUT /test/x%20!%40%23%24%25%5E%26()_%2B-%3D%3B'%2C.txt`). The result is 403 (`test_*_with_special_chars`).
- `curl --aws-sigv4 "aws:amz:us-east-1:s3" --user k:s "http://127.0.0.1:9711/b?list-type=2&prefix=a/b/"` → 403. The same URL with `%2F` → 200.
- botocore and the AWS SDKs happen to pre-encode the wire form, so they pass. That's why ceph/s3-tests didn't catch this.

A scratch build that normalizes both the path and the query (decode, then AWS-UriEncode) made all of the above pass: OpenDAL went from 82 to 112 passing behavior tests.

## Proposed fix

- `canonicalUri`: split the raw path on `/`, percent-decode each segment once, then UriEncode it with the unreserved set. Don't collapse `//` or resolve `.`/`..`: S3 doesn't normalize paths.
- `canonicalQueryString`: for each raw `name=value`, percent-decode both (the wire `+` means space in form encoding: decode it to a space, and the canonical form is then `%20`), then UriEncode both with the strict set (`/` → `%2F`). Sort by encoded name, then encoded value, as byte strings. Keep excluding `X-Amz-Signature` for presigned URLs.
- Make sure presigned-URL verification (`S3Authenticator` line ~176) and chunk/trailer signing use the same canonicalization.
- Keep rejecting malformed percent-escapes (`%G1`, a truncated `%A`) with 400, not 500.

## Tests / acceptance

- `SigV4Test` vectors: the AWS SigV4 test suite cases (`get-vanilla-query-unreserved`, `get-utf8`, `get-space`, the `get-slash*` family adapted for S3 no-normalize rules), plus requests whose wire form uses raw `/`, `!`, `'`, `(`, `)`, `*`, `@`, `$`, `,`, `;`, `=` and must verify against the canonical form a client computes.
- An authenticator test: the same logical request sent with fully-encoded and minimally-encoded wire forms verifies for both.
- Downstream: OpenDAL `cargo test behavior --features tests,services-s3` (see the parent issue) passes `test_list_*`, `test_create_dir`, `test_stat_dir`, and `test_*special_chars`.
