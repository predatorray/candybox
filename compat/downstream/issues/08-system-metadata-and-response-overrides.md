[s3] Persist standard object headers (Cache-Control, Content-Disposition, Content-Encoding, Content-Language, Expires) and honour response-* overrides

## Problem

`CandyLocator` (`candybox-common/.../CandyLocator.java`, format version 3) stores only `contentType` and `userMetadata`. The standard "system metadata" headers that S3 stores with an object are dropped on PUT and never returned on GET or HEAD:

`Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, and `Expires`, plus `x-amz-website-redirect-location`, which is lower priority.

The GetObject response-override query parameters are ignored too: `response-content-type`, `response-content-language`, `response-expires`, `response-cache-control`, `response-content-disposition`, and `response-content-encoding`. AWS honours them on signed requests (header-signed or presigned URLs), and that's how presigned download links set a filename.

Failing downstream tests:
- **Apache Arrow object_store** `put_get_attributes`: it PUTs with `ContentDisposition`, `ContentEncoding`, `ContentLanguage`, and `CacheControl`, and GET only returns ContentType plus metadata. Also `aws::tests::signed_url_query_value_with_space`, where a presigned GET with `response-content-disposition=attachment; filename="a b.txt"` returns no `Content-Disposition`.
- **Apache OpenDAL** S3 behavior: `test_write_with_cache_control`, `test_write_with_content_disposition`, `test_write_with_content_encoding`, `test_write_with_content_language`, `test_write_with_content_language_multipart` (set at CreateMultipartUpload), `test_presign_write_with_metadata`, `test_copy_with_metadata_multipart`, `test_read_with_override_cache_control`, `test_read_with_override_content_type`, `test_read_with_override_content_disposition`, and the three `test_stat_with_override_*`.

## Proposed fix

1. Storage format: add the system headers to the locator. Either add typed fields, or add a `Map<String,String> systemMetadata` keyed by lower-case header name, which is more future-proof. Bump `CandyLocator.FORMAT_VERSION` to 4 and keep decoding v3, as `AGENTS.md` requires ("bump its version and keep the old version decodable"), and update `CandyLocatorSerializer` plus its round-trip tests. Size accounting: S3 limits user metadata to 2 KB. Apply a similar bound so locators stay small in the LSM.
2. Write paths: PutObject, CreateMultipartUpload (stored with the pending upload and applied at Complete), and CopyObject. COPY directive: copy the source's system headers. REPLACE: take them from the request. Presigned PUTs take them from signed headers or query.
3. Read paths: GetObject/HeadObject emit the stored headers. `response-*` parameters on authenticated requests override them in the response (AWS rejects `response-*` on anonymous requests with 400. Decide and document).
4. The client/protocol layer must carry the new fields (`CandyboxClient`, protocol `Message` types), with versioned wire changes.

## Tests / acceptance

- Serializer tests: v3 records decode, and v4 round-trips.
- Gateway tests for each header on PUT, multipart, and copy (COPY/REPLACE), and for each `response-*` override, including presigned.
- Downstream: object_store `put_get_attributes` and `signed_url_query_value_with_space`, and the OpenDAL tests above.
- Update `DESIGN.md` (locator record format) and `compat/s3-tests/README.md` (metadata row).
