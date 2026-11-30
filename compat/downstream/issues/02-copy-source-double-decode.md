[s3] x-amz-copy-source is URL-decoded twice: CopyObject/UploadPartCopy of keys containing '%' target the wrong source

## Problem

`S3Handler.copyObject` and `S3Handler.uploadPartCopy` (`candybox-s3-gateway/.../s3/S3Handler.java`, around lines 412 and 744) do:

```java
PathParts src = PathParts.parse(stripLeadingSlash(uriDecode(copySource)));
```

`PathParts.parse` decodes the path again, so the header value is percent-decoded **twice**. Any source key that legitimately contains `%` resolves to a different key:

- boto3: `put_object(Key='pct%41key')`, then `copy_object(CopySource={'Bucket': b, 'Key': 'pct%41key'})`. The result is `404 NoSuchKey: No such Candy: box=b key=pctAkey`.
- Apache Arrow `object_store` stores non-ASCII path segments percent-encoded inside the key. Its `put_get_delete_list` integration test PUTs `/test-bucket/%25F0%259F%2599%2580/%25F0%259F%2598%2580.parquet`, so the key is the literal `%F0%9F%99%80/%F0%9F%98%80.parquet`. HEAD/GET/LIST of that key work, but `copy` sends `x-amz-copy-source: test-bucket/%25F0%259F%2599%2580/%25F0%259F%2598%2580.parquet` and Candybox looks up `🙀/😀.parquet` → 404. This aborts object_store's main `s3_test` and its unsigned-payload, SHA-256, and CRC64NVME variants.

AWS semantics: `x-amz-copy-source` is `bucket/key`, URL-encoded **once**, optionally with a leading `/` and an optional `?versionId=...` suffix. Decode exactly once. Split off the `?versionId=` suffix and split bucket from key on the *raw* value before decoding (a `?` or `/` that belongs to the key arrives encoded as `%3F`/`%2F`).

## Proposed fix

- Parse the copy source as follows. Strip one leading `/`. Split off a raw `?versionId=...` suffix (reject with 501/400 until versioning exists). Split bucket and key at the first `/` of the *raw* string. Percent-decode each part exactly once (UTF-8, `+` is a literal plus, not a space). Don't route the decoded value through `PathParts.parse`'s decoding.
- Apply the same helper to both CopyObject and UploadPartCopy.

## Tests / acceptance

- Unit tests for the parser: `b/a%2541` gives key `a%41`, `/b/%F0%9F%99%80/x` gives the emoji key, `b/a+b` gives `a+b`, `b/a%20b` gives `a b`, and `b/k?versionId=1` is rejected as unsupported.
- Handler tests: copy and upload-part-copy from keys containing `%`, `+`, a space, and non-ASCII characters.
- Downstream: object_store `aws::tests::s3_test` gets past `put_get_delete_list` (command in the parent issue).
