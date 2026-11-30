[s3] Server-side encryption headers are silently ignored (SSE-S3 / SSE-KMS / SSE-C)

## Problem

PutObject, CreateMultipartUpload, and CopyObject with `x-amz-server-side-encryption: AES256 | aws:kms` (plus `x-amz-server-side-encryption-aws-kms-key-id`) succeed. But the data isn't encrypted and the header isn't echoed on PUT, GET, or HEAD. SSE-C headers (`x-amz-server-side-encryption-customer-*`) are ignored too: an object written with a customer key can be read back *without* the key. `GET /b?encryption` returns an empty `ServerSideEncryptionConfiguration` stub. `compat/s3-tests/README.md` lists SSE as unsupported, but silently accepting the headers is the dangerous part. A client asking for encryption gets a 200 and believes the data is encrypted.

Failing downstream test: **Apache Arrow object_store** `s3_encryption`, run in CI with `AWS_SERVER_SIDE_ENCRYPTION=aws:kms`. It asserts that `x-amz-server-side-encryption` is present on GET ("object is not encrypted").

## Proposed fix (choose and document)

1. Minimum, and needed regardless: **reject** requests that ask for SSE the gateway doesn't implement. Return 501 NotImplemented, or 400 InvalidArgument for SSE-C, the way MinIO without KMS does. Don't silently drop the headers. This should land first.
2. SSE-S3 (`AES256`): encrypt Syrup data at rest with a gateway- or node-managed key (envelope encryption with per-object data keys, with the wrapped key stored in the locator: a format version bump). Echo the header on PUT, GET, and HEAD. Support the bucket default-encryption config (`PUT/GET/DELETE ?encryption`).
3. SSE-KMS: needs a KMS integration (pluggable key provider). Can come later.
4. SSE-C: the customer key is supplied per request, and only the key MD5 is stored. Reads need the key (400 if it's missing or wrong). Copy needs `x-amz-copy-source-server-side-encryption-customer-*`.

Notes: zero-copy CopyObject shares segments, so re-encrypting on copy, or copying between encryption modes, affects the design. Range GET over encrypted data needs a seekable cipher mode (for example AES-CTR, or GCM per chunk).

## Tests / acceptance

- Gateway tests: unsupported SSE gives an explicit error and nothing is stored. With SSE-S3 implemented, the header is echoed and the bytes in BookKeeper are not plaintext (fake `LedgerStore` inspection).
- Downstream: object_store `s3_encryption` with `AWS_SERVER_SIDE_ENCRYPTION=AES256` (or `aws:kms` once KMS exists).
