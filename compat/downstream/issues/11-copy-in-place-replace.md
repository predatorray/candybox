[s3] CopyObject onto itself with x-amz-metadata-directive: REPLACE is rejected (400)

## Problem

S3 lets you copy an object onto itself to change its metadata: same source and destination, with `x-amz-metadata-directive: REPLACE` plus new `Content-Type` / `x-amz-meta-*` / system headers. It's the only way to update metadata without re-uploading. AWS rejects a self-copy only when nothing changes (400 InvalidRequest: "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes").

Candybox returns 400 for the in-place REPLACE case. Failing downstream tests: **Apache OpenDAL** `test_copy_with_user_metadata_in_place` and `test_copy_with_content_language_in_place`.

## Proposed fix

- In `S3Handler.copyObject`, allow src == dst when the directive is `REPLACE` (or when tagging, storage class, or SSE would change, once those exist). Copy is zero-copy (`copyCandy` shares `SegmentRef`s), so an in-place copy is a new locator for the same key that points at the same segments with new metadata. Check that GC reference counting (`GarbageCollector`, segment refcounts) handles a locator replacing itself with the same segments, so the segments don't get released.
- Make sure REPLACE on a copy to a *different* key also applies the request's Content-Type and `x-amz-meta-*` (and the system headers from the system-metadata issue), and that COPY (the default) keeps the source's metadata.
- Keep the 400 InvalidRequest for a self-copy with `COPY` and no changes, using the AWS message.

## Tests / acceptance

- Handler and engine tests: an in-place REPLACE updates metadata and keeps the bytes, and after compaction and GC the bytes are still readable. A self-copy without changes gives 400.
- Downstream: the OpenDAL tests above.
