[s3] Implement object tagging (x-amz-tagging, Get/Put/DeleteObjectTagging)

## Problem

Object tagging isn't implemented. The `x-amz-tagging` header on PutObject, CreateMultipartUpload, and CopyObject (with `x-amz-tagging-directive`) is ignored. `?tagging` requests currently fall through to plain object operations and destroy data; that is tracked separately and must be fixed first, which makes them return 501.

Downstream: the **Apache Arrow object_store** `tagging` integration test (in `aws::tests::s3_test`) PUTs with tags, then reads `GET ?tagging` and parses a `<Tagging><TagSet>` document. object_store enables tagging by default (`disable_tagging=false`). Iceberg (`s3.write.tags.*`, `s3.delete.tags.*`) and S3 lifecycle rules also use tags.

## Proposed fix

- Store up to 10 tags per object (key ≤128 and value ≤256 UTF-16 chars, unique keys) with the object's locator. Use a new field (a `CandyLocator` format version bump that keeps old versions decodable) or a side record keyed by the object.
- `PUT /b/k?tagging`: replace the tag set. AWS does this without changing the object's ETag or Last-Modified, so a new locator version has to preserve the HLC-ordering semantics, or the tags have to live in a separate record. Decide based on the LWW rules in DESIGN.md.
- `GET /b/k?tagging` returns `<Tagging><TagSet><Tag><Key/><Value/></Tag>…</TagSet></Tagging>`. `DELETE /b/k?tagging` gives 204.
- `x-amz-tagging` (URL-query-encoded) on PUT, Create-MPU (applied at Complete), and Copy (`x-amz-tagging-directive: COPY|REPLACE`). Return `x-amz-tagging-count` on GET/HEAD.
- ACL interplay: GET/PUT tagging need READ/WRITE on the object (AWS has separate permissions; map them to the existing ACL model).

## Tests / acceptance

- Gateway and engine tests for the operations and limits (400 InvalidTag, BadRequest for >10 tags).
- Downstream: object_store `tagging`.
- ceph/s3-tests `test_*tagging*` added to the allowlist via calibration.
