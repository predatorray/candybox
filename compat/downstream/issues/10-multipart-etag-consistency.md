[s3] Multipart object ETag differs between CompleteMultipartUpload and HEAD/GET/List

## Problem

CompleteMultipartUpload returns `"<objectCrc32cHex>-<partCount>"` (`S3Handler.multipartEtag`), but HEAD, GET, and ListObjects return `Etag.of(info.crc32c())` for the same object, without the `-N` suffix. The object's ETag changes depending on which API you ask.

OpenDAL `test_writer_return_metadata` fails: the writer returns `"…bf85c75e-2"` and stat returns `"…bf85c75e"`. Any client that compares the ETag from the upload with a later HEAD, or uses it in `If-Match` (see the conditional-request issues), breaks. AWS returns the identical multipart ETag from Complete, HEAD, GET, List, and CopyObject (when the copy keeps parts).

## Proposed fix

- Make the ETag a function of the stored locator. If `CandyLocator.parts()` came from a multipart completion, return `crc-N`, where N is the number of parts the client uploaded. The locator's `parts` list may not be 1:1 with client parts if Syrup chunking splits them. If it isn't, persist the client part count (a format change: bump the `CandyLocator` version and keep v3 decodable) or a flag plus count.
- Use one helper for every response that carries an ETag: PUT, Complete, HEAD, GET, ListObjects v1/v2, ListObjectVersions stub, CopyObject/CopyPart results, and DeleteObjects where relevant.
- For CopyObject of a multipart source, AWS returns a new single-part-style ETag for the copied object. Decide on it and document it.
- `If-Match` / `If-None-Match` evaluation must use the same ETag form.

## Tests / acceptance

- Gateway tests: after a multipart upload, the ETag from Complete equals the ETags from HEAD, GET, and List.
- Downstream: OpenDAL `test_writer_return_metadata`.
