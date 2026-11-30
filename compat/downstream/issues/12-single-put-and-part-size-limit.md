[s3] Single PUT and UploadPart are capped at ~16 MiB; common client defaults use 32–64 MiB parts

## Problem

`S3GatewayConfig.maxRequestBodyBytes()` = `min(s3.max-object-bytes, Message.maxInlineDataBytes(maxFrameSizeBytes))`. The node protocol frame is 16 MiB plus 64 KiB of metadata (DESIGN.md, "Max protocol frame"), so any single PUT **or UploadPart** body above ~16 MiB is rejected with 400/413 EntityTooLarge. AWS allows 5 GiB per PUT and per part, and S3-compatible servers accept large parts too.

Real clients exceed 16 MiB by default:
- Hadoop S3A: `fs.s3a.multipart.size` defaults to **64M** (used by Paimon, Flink's `flink-s3-fs-hadoop`, Spark, Hive, ...).
- Iceberg `S3FileIO`: `s3.multipart.part-size-bytes` defaults to 32 MiB.
- Apache OpenDAL `test_writer_copy_from_interleaved` does an 18 MiB single PUT → `400 EntityTooLarge`.
- Many SDK "upload a file" helpers switch to multipart only above a threshold, which can be larger than 16 MiB.

The gateway also aggregates the whole request in memory (`S3GatewayServer` with `HttpObjectAggregator`; see #164 about bounding buffered upload bytes), so just raising the frame size would multiply heap pressure.

## Proposed fix (design required)

- Stream large bodies from the gateway to the owning node in bounded chunks instead of one inline frame. For example: a streaming PUT/part session (open, data chunks, commit) over the existing framed protocol, where the node writes chunks to a Syrup as they arrive. Or have the gateway split a large single PUT into internal parts and commit them atomically as one locator. That locator already supports multi-part `parts`.
- Remove full-request aggregation for PUT/UploadPart in the gateway: use streaming `HttpContent` handling with backpressure (ties in with #164), while still computing SigV4 payload hashes and checksums incrementally.
- Keep `s3.max-object-bytes` (default 5 GiB) as the only user-facing single-PUT limit, and document part limits: 5 MiB minimum except the last part, 5 GiB maximum, 10,000 parts.

## Tests / acceptance

- Integration test (in `candybox-integration-tests`): 64 MiB UploadPart and 100 MiB single PUT round-trip with bounded gateway heap.
- Downstream: OpenDAL `test_writer_copy_from_interleaved`. Hadoop S3A with default `fs.s3a.multipart.size` (Paimon `paimon-s3-impl` tests writing more than 64 MiB, or a targeted S3A test).
- Update DESIGN.md "size limits" and `compat/s3-tests/README.md` limitations.
