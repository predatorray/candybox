[s3] Use MD5-based ETags: AWS SDK for Java v1 rejects every PutObject ("Unable to verify integrity of data upload")

## Problem

Candybox ETags are CRC32C-derived (`Etag.of(crc32c)` → `"000000000000000000000000<crc32c-hex>"`, see `candybox-s3-gateway/.../s3/Etag.java`). For a single-part PUT without SSE-KMS/SSE-C, AWS returns the hex MD5 of the body, and **AWS SDK for Java v1** checks that on every `putObject`. It computes the body's MD5 client-side, compares it with the returned ETag, and throws:

```
com.amazonaws.SdkClientException: Unable to verify integrity of data upload. Client calculated content hash
(contentMD5: lHP90NiApDwht3eNNIchVw== in base 64) didn't match hash (etag: 0000000000000000000000001930a705 in hex)
calculated by Amazon S3.
```

Failing downstream test: **Apache Flink** `flink-s3-fs-base` `SeaweedFsTestContainerTest.testPutObject`, seen once the region issue is bypassed. SDK v1 is still used by Flink's Presto-based `flink-s3-fs-presto`, Hadoop < 3.4 S3A, Presto/Trino legacy connectors, Paimon/Flink test fixtures, and many enterprise apps. SDK v1 `getObject` also validates the MD5 of the downloaded body against the ETag for non-ranged GETs of single-part objects, which can raise the same class of error on reads. Others compare ETags with locally computed MD5s for sync (for example `aws s3 sync`-like tools, rclone with `--checksum`, and s3cmd). `compat/s3-tests/README.md` already lists "MD5-based ETags" as unsupported.

## Proposed fix

- Single PUT: compute the MD5 of the body (the gateway already holds the full body: `bodyBytes(...)`) and return `"<md5-hex>"` as the ETag. Persist it in the locator: a new field, with a `CandyLocator` format version bump that keeps v3 decodable. Old objects without a stored MD5 keep the CRC-style ETag.
- Multipart: each UploadPart returns `"<md5(part)>"`. Complete returns `"<md5(concat(binary md5 of each part))>-<N>"`. Store it (see the multipart-ETag consistency issue: every API must return the same value).
- CopyObject (zero-copy) keeps the source's MD5 ETag for single-part sources, since the bytes are identical. For multipart sources AWS computes a new ETag; document what Candybox does.
- Content-MD5 request verification (see the checksum issue) can reuse the same digest.
- Keep CRC32C for internal integrity. ETag is the S3-visible identifier, so `If-Match` and the other preconditions must compare against the stored ETag form.
- Optional, for cost: config `s3.etag.mode=md5|crc32c` (default md5) for deployments that prefer to skip MD5 CPU cost.

## Tests / acceptance

- Gateway tests: PUT returns the MD5 ETag. HEAD, GET, and List return the same value. The multipart form follows the AWS algorithm (check against a known vector from the AWS docs). Legacy locators still return their CRC ETag.
- Downstream: Flink `flink-s3-fs-base` `SeaweedFsTestContainerTest#testPutObject` (needs the region option too), and a small AWS SDK v1 putObject/getObject round-trip test in `candybox-integration-tests`.
- Update `compat/s3-tests/README.md` (move "MD5-based ETags" out of unsupported, with evidence), plus DESIGN.md and the README claims.
