[s3] Verify Content-MD5 and x-amz-checksum-* on non-chunked uploads and echo checksums back

## Problem

Integrity headers on plain (non-`aws-chunked`) uploads are accepted and **ignored**, so corrupted bodies are stored with 200 OK:

```bash
# body does not match the header; every line returns 200
curl --aws-sigv4 aws:amz:us-east-1:s3 --user candybox:candyboxsecret -X PUT -H 'Content-MD5: AAAAAAAAAAAAAAAAAAAAAA==' --data-binary tampered http://127.0.0.1:9711/b/k
curl ... -H 'x-amz-checksum-crc32c: AAAAAA==' ...
curl ... -H 'x-amz-checksum-sha256: uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=' ...
```

Only the `aws-chunked` trailer checksums (`x-amz-checksum-crc32` / `-crc32c`) are checked (`S3Authenticator` around lines 336–351). AWS verifies `Content-MD5` (400 `BadDigest`; 400 `InvalidDigest` if malformed) and `x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}` (400 `BadDigest`, "The x-amz-checksum-… you specified did not match the calculated checksum") on PutObject, UploadPart, and the multipart Complete checksum fields. It then **echoes** the checksum header in the PUT/UploadPart response, and returns it on GET/HEAD when the request has `x-amz-checksum-mode: ENABLED`.

Failing downstream tests:
- **Apache Arrow object_store** `aws::tests::signed_url_with_signed_checksum_header_is_enforced`: a presigned PUT with a signed `x-amz-checksum-sha256` and a tampered body is not rejected.
- **Apache OpenDAL** S3 behavior: `test_write_with_checksum`, `test_write_with_any_checksum`, `test_write_with_checksum_mismatch`, `test_writer_with_checksum_multipart`, `test_writer_with_any_checksum_multipart`, and `test_writer_with_checksum_multipart_mismatch`. OpenDAL also fails the *successful* ones because "service completed the write without confirming the checksum", meaning the response lacks the echoed `x-amz-checksum-*`.

## Proposed fix

- In the gateway's PUT/UploadPart body path (`S3Handler.putOrCopy`, `uploadPart`, `bodyBytes`), compute any requested digest over the received body: MD5 for `Content-MD5`, and the named algorithm for `x-amz-checksum-*` / `x-amz-sdk-checksum-algorithm`. Compare before committing to the store, and reject with the AWS error codes.
- Echo `x-amz-checksum-<alg>` on PutObject and UploadPart responses. Persist the full-object checksum, and the per-part checksums for multipart (`ChecksumCRC32C` etc. in CompleteMultipartUpload and ListParts), so GET/HEAD with `x-amz-checksum-mode: ENABLED` can return it. For CRC32C the stored object CRC (`info.crc32c()`) already exists, so echoing CRC32C is nearly free. Other algorithms need storage, which is a locator format change: bump the version and keep the old one decodable.
- Add CRC64NVME (the AWS SDK default since 2025) to the supported algorithms.

## Tests / acceptance

- Gateway tests: a mismatched Content-MD5 or checksum gives 400 BadDigest and nothing is stored. A matching one gives 200 with the checksum echoed. A malformed value gives 400 InvalidDigest/InvalidRequest. Cover multipart per-part and complete-level checksums.
- Downstream: object_store `signed_url_with_signed_checksum_header_is_enforced` (signature-enforcement step), and the OpenDAL checksum tests.
- `compat/s3-tests/README.md`: refine the "Full object attributes / checksum APIs" row.
