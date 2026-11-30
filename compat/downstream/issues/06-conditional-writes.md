[s3] Support conditional writes: If-None-Match / If-Match on PutObject, CompleteMultipartUpload, CopyObject and DeleteObject(s)

## Problem

Candybox ignores every write-side precondition and always performs the write. This is the biggest functional gap for table formats and object-store libraries, which rely on S3 conditional writes (GA on AWS since 2024) for atomic commits and locking.

| Request | Expected (AWS) | Candybox |
|---|---|---|
| `PUT /b/k` with `If-None-Match: *` and `k` existing | 412 PreconditionFailed | 200, overwrites |
| `PUT /b/k` with `If-Match: "<etag>"` (stale or missing object) | 412 (409 ConditionalRequestConflict on a race; 404 NoSuchKey if absent) | 200, overwrites |
| `POST /b/k?uploadId=..` CompleteMultipartUpload with `If-None-Match: *` / `If-Match` | 412 | 200 |
| CopyObject with `If-None-Match: *` / `If-Match` (destination preconditions) | 412 | 200 |
| CopyObject with `x-amz-copy-source-if-match`, `-if-none-match`, `-if-modified-since`, `-if-unmodified-since` (source preconditions) | 412 | 200 |
| `DELETE /b/k` with `If-Match: "<etag>"` (stale) | 412 | 204, deletes |
| DeleteObjects with a per-object `<ETag>` (stale) | per-key `<Error><Code>PreconditionFailed` | deleted |
| Presigned PUT with a signed `if-none-match: *`, replayed | 412 | 200 |

Downstream tests that fail only because of this:
- **Apache Arrow object_store** (`AWS_CONDITIONAL_PUT=etag`, `AWS_COPY_IF_NOT_EXISTS=multipart`, exactly as in its CI): `put_opts` (PutMode::Create/Update), `copy_if_not_exists` (UploadPartCopy, then CompleteMultipartUpload with `If-None-Match: *`), and `aws::tests::signed_url_conditional_create_blocks_overwrite`.
- **Apache Iceberg** `aws` integration `TestObjectStoreUtil.validateS3ConditionalWrites`: it expects `Status Code: 412` and the message "At least one of the pre-conditions you specified did not hold". Iceberg uses this for `S3FileIO` atomic writes.
- **Apache OpenDAL** S3 behavior: `test_write_with_if_not_exists`, `test_write_with_if_match`, `test_write_if_not_changed`, `test_writer_write_with_if_not_exists`, `test_writer_write_with_if_match`, `test_writer_copy_from_mismatched_if_match_preserves_target`, `test_copy_with_if_not_exists_to_existing_file`, `test_copier_with_if_not_exists_to_existing_file`, `test_copy_with_if_match_mismatch`, `test_copy_if_not_changed`, `test_delete_with_if_match_missing`, `test_delete_with_if_match_mismatch`, `test_batch_delete_with_if_match`, and `test_delete_if_not_changed`.

## Design notes

- Each partition has a single fenced owner (`PartitionOwnership`), so the owner can evaluate the precondition and apply the write atomically: check the current locator and append under the partition's write path. The precondition has to be evaluated **on the owner node**, not in the gateway, or concurrent writers through different gateways race. Carry the condition in the protocol request, for example an optional expected-ETag/CRC or `must-not-exist` flag on PUT, complete-multipart, copy, and delete. Opcode/wire changes must follow the versioned-format rules in `DESIGN.md` and `AGENTS.md`.
- The engine already has `BoxEngine.deleteCandyConditional(CandyKey, Hlc expectedHlc)` (`candybox-lsm/.../engine/BoxEngine.java`). Generalize it into a conditional put/copy/complete. ETags are CRC32C-derived (`Etag.of(crc32c)`), so `If-Match` compares the CRC32C ETag. For multipart objects, compare the multipart ETag form (see the multipart-ETag issue).
- A cross-partition copy destination is evaluated on the destination's owner.
- Error mapping: 412 `PreconditionFailed` with the AWS message text, and 409 `ConditionalRequestConflict` when a concurrent conditional write wins between check and commit, if that window can exist.

## Tests / acceptance

- Engine tests (`BoxEngineTest`) for conditional put/copy/delete semantics, including after handover (fencing) and with tombstones.
- Gateway handler tests for each row of the table.
- Downstream (commands in the parent issue): object_store `s3_test` with `AWS_CONDITIONAL_PUT=etag`, Iceberg `TestObjectStoreUtil`, and the OpenDAL tests listed above.
- Update `compat/s3-tests/README.md`: move "conditional writes" into the supported scope only with evidence. Also update `DESIGN.md`, since the write path changes.
