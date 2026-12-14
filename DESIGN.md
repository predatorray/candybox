# Candybox — Design

Candybox is a distributed, S3-like object store whose storage engine is a distributed LSM tree built
on **Apache BookKeeper** ledgers. This document captures the architecture, on-ledger/record formats
(with their version bytes), size limits, compaction, manifest recovery, and garbage collection.

The implementation includes hash-partitioned Boxes with fenced ownership, cluster-aware TCP
clients and a CLI, multipart uploads and range reads, a path-style S3 gateway, and an admin API
with a web dashboard. It also includes an opt-in allocation-enumeration backstop for ledger GC
and managed namespace lifecycle operations. See §12 for current limits and §13 for compatibility
and failure-test coverage.

## 1. Domain glossary

| Term | S3 analogue | Meaning |
|---|---|---|
| **Box** | Bucket | A named container of Candies (`BoxName`, 3–63 chars `[a-z0-9-]`). |
| **Candy** | Object | An immutable blob + user metadata, addressed by a **CandyKey** within a Box. |
| **CandyKey** | Object key | Within-Box UTF-8 key; ordered by **unsigned UTF-8 byte** order everywhere. |
| **CandyLocator** | — | The small LSM *value*: a pointer to where a Candy's bytes live, plus metadata. |
| **Syrup** | — | A BookKeeper ledger holding raw Candy bytes, chunked across entries. |
| SSTable / memtable / WAL / manifest | — | Conventional LSM names. |

## 2. Architecture & module map

A cluster of **storage nodes** owns writes, reads, and compaction; a **thin client** routes requests
to nodes over a framed TCP protocol. The S3 gateway and admin API are stateless frontends that
use the cluster client for object access. The storage engine uses narrow SPIs with in-memory
fakes, so it can be tested without BookKeeper, ZooKeeper, or sockets.

```
candybox-common         Domain types, versioned serialization, HLC, config, CRC32C, bloom filter, authentication, authorization, TLS.
candybox-bookkeeper     LedgerStore SPI + in-memory fake + real BookKeeper impl. (only module touching raw BK)
candybox-coordination   Coordination SPI (membership, leases w/ fencing tokens, CAS kv) + in-memory fake + real ZooKeeper impl.
candybox-lsm            Memtable, WAL, SSTable, Syrup chunking, manifest, merge/read path, compaction. Depends only on the two SPIs.
candybox-protocol       Framed TCP codec, SASL exchanges, and Transport SPI (Netty NIO server, blocking client, loopback fake).
candybox-server         Storage node: wires LSM behind the protocol; fenced partition ownership + handover; background compaction + GC workers; health/metrics; runnable entrypoint.
candybox-client         Thin client over Transport, cluster-aware router, and the `candybox` command-line tool.
candybox-s3-gateway     Path-style S3 HTTP adapter with optional SigV4 authentication, ACL enforcement, and TLS.
candybox-admin-api      JSON API, cluster metrics scraping, and static dashboard hosting at /ui/.
candybox-web            React/TypeScript dashboard packaged with the Maven frontend profile.
candybox-dist           Packages the runnable distribution (`bin/ lib/ conf/`).
candybox-standalone     Dev/test only: embedded ZooKeeper + in-process bookies + one node + the S3 gateway in one JVM (throwaway data).
candybox-charts         Helm chart for Kubernetes deployments.
candybox-integration-tests  Embedded BookKeeper (LocalBookKeeper, bundles in-JVM ZooKeeper) end-to-end + contract ITs.
```

Dependency rule: `candybox-lsm` depends **only** on the two SPIs (`bookkeeper`, `coordination`) and
`common`; it never sees the raw BookKeeper or ZooKeeper clients.

## 3. Consistency model (locked decision)

- Every mutation carries a **Hybrid Logical Clock (HLC)** timestamp `(physicalMillis, logicalCounter,
  nodeId)`. Reads resolve a key to the **highest HLC** (LWW); the deterministic final tiebreaker is
  `nodeId`. HLC beats a raw wall clock (a fast clock cannot permanently win or resurrect deletes) and
  beats a global counter (no coordination bottleneck).
- **Hash-partitioned Boxes, leased single-owner-per-partition.** Every Box is split into a
  creation-time-fixed number of **hash partitions** (`Partitioning`: CRC32C of the key's UTF-8 bytes
  mod the count in the Box's `BoxDescriptor`; default 8, `partitions.per.box.default`). Each
  partition is an independent LSM engine — its own WAL, memtable, manifest, SSTables, and Syrups —
  and at any instant one node owns a partition and is the sole writer of it. Ownership is a movable,
  ZK-leased, **fenced** per-partition assignment, so one Box's write load spreads across the
  cluster (see §7a for the balancer).
- **The owner stamps the HLC at ingest** (never the client), so client clock skew is irrelevant.
- Because every key maps to exactly one partition and a single fenced owner serializes all writes
  for a partition, the system is **effectively per-key linearizable on the owner**. The
  eventual-consistency window is confined to ownership handover (a fenced old owner may briefly
  serve a stale memtable read, but its *writes* fail). Operations spanning partitions are weaker by
  construction: `deleteRange` is one tombstone per partition (idempotent, not atomic across them),
  listings are scatter-gather merges (each partition's page is consistent; the merged page is not a
  snapshot), and a cross-partition `rename` is copy-then-delete across two owners and only
  **eventually atomic** — it converges to "source gone, destination present" via a durable
  rename-intent journal, an atomic destination receipt, and a coordination rendezvous marker (§6).
  With participant recovery and successful maintenance/coordination, the captured source version
  is eventually deleted without client retry; a later source rewrite survives. Readers may see
  both keys during reconciliation. A
  same-partition `rename` is still fully atomic (one owner, one write lock). This is the guarantee
  Candybox documents — not general eventual consistency.

### HLC recovery on handover (critical correctness point)

`HybridLogicalClock.tick()` is monotonic even if the wall clock regresses (it bumps the logical
counter at the frozen physical time). On handover the new owner **replays the prior WAL/manifest,
observes the maximum durable HLC, and advances its clock past it (`observe`) before stamping anything.**
Skipping this would let a newer write get a *lower* HLC and be silently dropped by the read path.
Covered by `BoxEngineTest.handoverWithRegressedClockDoesNotLoseLatestWrite` (fake) and
`Phase1EngineIT.unflushedWritesAreRecoveredFromTheWal` (real BookKeeper). The WAL max alone is **not**
enough: right after a flush (which every graceful handover does) the WAL is empty and the newest HLCs
live only in SSTables. So each flush records the max HLC of the flushed memtable (point mutations and
range tombstones) as a monotonic high-water `maxHlc` in the manifest, the recovering owner observes
`max(manifest maxHlc, WAL max)` even when the WAL is empty, and records that max in its own rotation
edit (which also flushes a non-empty replay, §7). Like the WAL path, `observe` fails recovery loudly
if the recorded HLC leads the local clock by more than `maxClockSkewMillis`.

## 4. Ledger roles & lifecycle

Candybox uses four ledger roles.

- **WAL ledger** — per-partition write-ahead log. Each entry is a tagged record (§5). The owner
  waits for an ack-quorum durable append before applying the record to the memtable. During
  handover, **recover-open** fences the old writer and seals the ledger at a deterministic LAC.
  Each flush rotates to a fresh WAL.
- **SSTable ledger** — an immutable sorted run from a flush or compaction (see §5 for the format).
- **Syrup (data) ledger** — raw Candy bytes, fixed-size chunks (one chunk = one entry), each with its
  own crc32c. One Syrup fills across many Candies and rolls to a new one at a size cap; a Candy that
  straddles a rollover is described by multiple `SegmentRef`s.
- **Manifest ledger** — append-only LSM metadata (Pulsar managed-ledger style); see §7.

Integrity: WAL / SSTable-block / manifest entries rely on **BookKeeper's per-entry digest** (CRC32C).
App-level CRC is used only for **end-to-end** Candy validation: a per-chunk crc on each Syrup entry
(partial validation on streaming/retry) and a per-part crc32c in the locator (checked on read by `SyrupReader.readParts`).

## 5. Record formats (all versioned)

Every persisted record begins with a **format version byte** for forward compatibility. Encoding is
big-endian via `BinaryWriter`/`BinaryReader`; length prefixes and small counts use unsigned LEB128
varints, and every decode is bounds-checked (a corrupt buffer cannot over-read or over-allocate).

**CandyLocator** (`CandyLocatorSerializer`, **version 4**), the LSM value, capped at 256 KiB:
```
byte    formatVersion (=4)
byte    type (1=PUT, 2=DELETE tombstone)
long    hlc.physicalMillis
varint  hlc.logicalCounter
int     hlc.nodeId
varlong createdAtMillis
byte    contentType present? [+ string]
varint  userMetadata count   [+ {string key, string value}]
varint  part count           [+ Part records]
  Part:
    varlong partLength
    varint  chunkSize
    int     crc32c (per-part end-to-end)
    varint  segment count    [+ {varlong syrupId, varlong firstEntryId, varlong lastEntryId}]
byte    owner present?   [+ string "Type:name"]
varint  grant count      [+ string "grantee:OP[+OP...]"]
varint  extension field count [+ {byte tag, bytes payload}]      (v4+)
  tag 1 = ETag: bytes md5 (16), varint multipartCount (0 = single PUT)
  tag 2 = object headers: varint count [+ {string lower-case name, string value}], name order
  tag 3 = object tags: varint count [+ {string key, string value}], key order
```
The locator is a list of *parts*. A single PUT produces a one-element list. Multipart completion
assembles its parts in part-number order. Copy and rename preserve the source's parts. Each Part
has uniform chunk sizing and its own end-to-end CRC32C. Short-tail chunks occur only at part
boundaries, where the read path knows to look (see `MULTIPART_RANGE_PLAN.md`). A DELETE tombstone
carries an empty parts list. The 256 KiB cap accommodates a 10,000-part multipart Candy
(~200 KiB).

Version 4 appends tagged extension fields, written once each in ascending field-number order. A
tag byte is the field number (1-127), with bit `0x80` set when readers must understand the field.
A reader keeps an unknown non-critical field as an opaque `LocatorExtension` and writes it back
unchanged whenever the locator is rewritten or its parts reused (ACL change, copy, rename, relay),
so an additive field such as stored checksums (#261) can be introduced inside v4 without a
coordinated upgrade: older v4 readers carry it along. A non-critical field must therefore stay
valid whenever the parts are reused unchanged; a field older readers must not ignore is marked
critical, and a reader rejects an unknown critical field (so it still needs every reader upgraded
first). Every locator is written as v4, including tombstones and objects without an ETag (field
count 0). Field 1 (non-critical) is the S3 ETag (`ObjectEtag`): the MD5 of a single PUT's bytes, or for a multipart upload of N
parts the MD5 of the concatenated binary part MD5s with `multipartCount = N`. The owner computes the
MD5 alongside the CRC32C while writing Syrups; it is metadata only, and integrity checks still use
CRC32C. A multipart ETag's part count must equal the locator's part count. Copy and rename keep the
source's ETag. A v3 locator reads back with no ETag, and the
gateway then derives the older CRC32C-form ETag. Per-part MD5s are not stored in the locator,
because 16 bytes per part would exceed the cap for a 10,000-part object.

Field 2 (non-critical, #244) holds the standard S3 object headers (`ObjectHeaders`):
`Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language` and `Expires`, keyed
by lower-case name with values verbatim. It is written only when the object has at least one, so a
locator without headers is byte-identical to before. Their UTF-8 names and values are bounded to a
fixed 8 KiB in total (`ObjectHeaders.MAX_BYTES`, not configurable and separate from the user-metadata
limit), checked by the client and authoritatively by the owner on PUT, CreateMultipartUpload and
replacing copies, so they add at most ~8 KiB to a locator. A reader accepts any lower-case name in
the field; the S3 gateway stores and emits only those five. A plain copy, a rename, an ACL change
and a relay keep the field; a metadata-replacing copy replaces it with the request's (possibly
none). Because it is non-critical, a v4 reader that predates it keeps it as an opaque
`LocatorExtension` and writes it back unchanged; such a reader serves the object without the
headers, and a replacing copy on it would keep the source's headers, which is why replacing copies
use a request body version such nodes reject (§6). No locator version bump is needed.

Field 3 (non-critical, #250) holds the object's S3 tag set (`ObjectTags`): at most 10 tags with
unique keys of 1–128 and values of 0–256 Unicode characters (code points; S3's limits, so at most 15 KiB of
UTF-8), sorted by key, no control characters other than tab. It is written only when the object
has a tag, so an untagged locator is byte-identical to before. The client and authoritatively the
owner validate the set on PUT, CreateMultipartUpload, tag-replacing copies and PutObjectTagging.
A plain copy, a metadata-replacing copy, a rename, an ACL change and a relay keep the field; a copy
with `x-amz-tagging-directive: REPLACE` replaces it with the request's (possibly none); an
overwrite or delete drops it with the version. **PutObjectTagging / DeleteObjectTagging** are a
metadata-only rewrite like PutObjectAcl (`BoxEngine.setCandyTags`): a new locator with a fresh HLC
over the same parts, keeping the ETag, `createdAtMillis` (S3 `Last-Modified`), ACL, metadata and
every other field, so tag changes order with every other write of the key by LWW. Like field 2, a
v4 reader that predates the field keeps it opaque and writes it back unchanged (it serves the
object without tags), so no locator version bump is needed.

**Mutation** (`MutationSerializer`, version 1) — point WAL record and SSTable record: `version |
bytes(key) | bytes(serialized CandyLocator)`.

**RangeTombstone** (`RangeTombstoneSerializer`, version 1) — the `deleteRange` marker: `version |
nullable bytes(startInclusive) | nullable bytes(endExclusive) | long physicalMillis | varint
logicalCounter | int nodeId`. Carries no Syrup segments; shadows every key in `[start, end)` whose
locator HLC is older.

**WAL entry** (`WalEntrySerializer`) — the WAL is a kind-tagged log so point mutations and range
deletes and atomic batches replay in one ordered pass: `byte kind (1=point mutation, 2=range delete,
3=atomic batch, 4=rename PUT plus receipt) | payload`. Kinds 1 and 2 retain their original payloads. Kind 3 has
`byte batchVersion (=1) | varint count | bytes(serialized Mutation)[count]`, bounded to 128 mutations
and 1 MiB including framing (below BookKeeper's default 5 MiB frame limit; deployments must allow
at least this payload plus BookKeeper overhead). Same-partition rename writes the destination PUT
and source DELETE as one batch in one ledger entry; neither memtable mutation is applied until it
is durable. Recovery decodes the entire batch before applying any member and reports the maximum
HLC across all members, point records and range deletes. Unknown versions, truncated members,
invalid counts and trailing batch bytes fail recovery. Legacy point/range WAL entries stay readable.
See OPERATIONS.md for the required coordinated upgrade before writing kinds 3/4 or manifest v7.

**Syrup chunk entry**: `int crc32c | payload[<= chunkSize]`. The crc covers the payload only.

**ManifestEdit** (`ManifestSerializer`, **version 10**): `version | addedTables[]
| removedTableLedgerIds[] | addedSyrups[] | removedSyrups[] | (bool, varlong) newWalLedgerId
| ownerFencingToken | addedUploads[] | upsertParts[] | removedUploads[] | addedRenameIntents[]
| removedRenameIntents[] | (bool, hlc) maxHlc | addedPendingDeletes[(varlong id, varlong since)]
| removedPendingDeletes[] | addedRenameReceipts[] | removedRenameReceipts[]`, where each `SSTableMeta`
is `varlong ledgerId | varint level | bytes minKey | bytes maxKey | varlong entryCount
| varlong sizeBytes | referencedSyrups[] | (bool, span) rangeTombstoneSpan | (bool, hlc) minPointHlc`
(v5+: the keys its range tombstones cover, each bound optional, used to pick compaction inputs; and
the oldest HLC among its points, used by the range-tombstone drop rule; older tables read back
without either). The
multipart-tracking trailing fields (v2) carry in-flight upload state: a `MultipartUploadState`
record per `addedUpload`, a `(uploadId, partNumber, Part)` triple per `upsertParts`, and a string
per `removedUpload`. The v3 trailing fields carry in-flight **rename intents** (one per cross-partition
`rename` the partition owns the source of, each pinning the source key and its HLC); like upload
state they are replayed on handover, so a takeover finalizes (or abandons) a rename exactly where
the prior owner left it. The v4 trailing `maxHlc` is the HLC high-water mark (see §3); v2/v3 records
read back without one. The v6 trailing fields are the ledgers awaiting physical deletion by GC (§9);
v2–v5 records read back with none. Version 7 adds destination rename receipts, retained until
source acknowledgement; v2–v6 read with no receipts. Version 8 appends to every multipart `Part`
record (in `addedUploads` and `upsertParts`) an optional MD5 (`bool present [+ bytes md5]`), the
in-flight part's S3 ETag; v2–v7 parts read back without one. Version 9 adds to each
`addedUploads` record, after its user metadata, the upload's standard object headers (the locator
field 2 encoding), applied to the object at completion. An edit is written as v9 only when one of
its added uploads (a CreateMultipartUpload or a checkpoint re-adding it) carries headers, and as a
byte-identical v8 otherwise, so a binary that predates v9 can still recover every partition with no
such upload in its current manifest; v2–v8 uploads read back without headers. Version 10 adds to
each `addedUploads` record, after its headers, the upload's tag set (the locator field 3
encoding, `x-amz-tagging` on CreateMultipartUpload), applied at completion; an edit is written as
v10 only when one of its added uploads carries tags (else v9 or v8 as above), and v2–v9 uploads
read back without tags. WAL kind 4 uses version 1 and encodes the
mutation and receipt in the same BookKeeper entry. A receipt carries the rename token, Box
incarnation, relay token, source partition/key/HLC, destination key, and full resulting locator.
Flush and recovery checkpoint receipts in the same manifest edit that rotates away their WAL.
Destination admission caps unacknowledged receipts at 1 MiB of serialized records (including
per-record length overhead) and 1,024 records before WAL append. Excess requests receive Busy;
ACK cleanup frees capacity. This reserves most of the default 5 MiB backend entry for other
checkpoint metadata; the general manifest-size bound remains a separate concern.
These new formats require upgraded readers before use; rolling format activation is a separate
compatibility concern (#157).

**Protocol frame** (`FrameCodec`): `magic(2)=0xCB0F | version(1)=1 | opcode(1) | length(4) | payload`.
**Message body** (`MessageCodec`): `bodyVersion(1) | <per-opcode fields>`.

**Node listener** (`TcpTransportServer`): Netty NIO — an acceptor loop, a few I/O event loops doing
the framing, and a separate handler pool the (blocking) dispatcher runs on, so ledger I/O never
stalls an event loop. A connection costs a file descriptor rather than a thread. Netty pins each
connection to one handler executor, which keeps that connection's responses in request order — the
frame header carries no request ID, so a client matches responses positionally. Requests are
pipelined up to `server.max.inflight.per.connection`, beyond which (or while the peer is not
draining responses) reads are suspended; `close()` stops accepting first and drains in-flight
requests before cutting sockets. The client side (`TcpTransport`) stays blocking. Routers borrow
one exclusive connection per RPC from a bounded per-node pool (default four), with bounded admitted
RPCs (default 64). Separate acquisition and monotonic overall RPC deadlines cover waiting, routing,
backoff, setup and I/O. Only known-unsent failures or explicit routing responses permit retry;
a timeout after dispatch has an unknown mutation outcome. Shutdown cancels admission/waiters and
closes pooled sockets immediately. See OPERATIONS.md for configuration and late setup cleanup.

### SSTable on-ledger layout (`SSTableFormat`, footer version 2)

```
entry 0 .. B-1   data blocks    (each: varint count + [varint len, Mutation bytes]*, key-ascending)
entry B          bloom block    (serialized BloomFilter over all keys)
entry B+1        index block     (varint count + [bytes lastKey, varlong dataBlockEntryId]*)
entry [B+2]      range-del block (v2, optional: varint count + [bytes RangeTombstone]*, by start)
entry (=LAC)     footer          (int magic=0x53535442 | byte version | varlong bloomEntryId |
                                  varlong indexEntryId | varint numDataBlocks | varlong numEntries |
                                  bytes minKey | bytes maxKey | bool hasRangeDel [+ varlong entryId])
```
One block ⇒ one ledger entry; the data-block size target is ~64 KiB. The reader finds the footer at
`lastAddConfirmed()`, loads the index + bloom + range tombstones eagerly, and reads data blocks
lazily. Point lookups consult the bloom filter, binary-search the index, then scan one block; forward
scans iterate blocks from the one containing the start key, reverse scans walk blocks high-to-low.
Within a single SSTable each key appears once (the memtable and merge de-duplicate by LWW), so the
file holds unique, ascending keys. **Footer v1 (no range-del block) is still readable**; v2 adds the
optional range-tombstone block, and a table may be *range-only* (zero data blocks). A table's
`minKey/maxKey` bound its point keys; range tombstones can reach beyond them, so the read path
consults range tombstones across all tables rather than pruning by point range.

## 6. Read / write / merge path

- **put**: validate → stream bytes into Syrups (`SyrupManager`) → stamp HLC → build `CandyLocator` →
  append to WAL → apply to memtable (LWW). Auto-flush when the memtable exceeds its byte threshold.
  A body of at most `syrupDedicatedThresholdBytes` (4 MiB by default) is written under the
  partition write lock into the shared open Syrup, so small objects do not cost a ledger each. A
  larger body (#275), and a multipart part of the same size, goes through a staged write (below)
  instead: its chunk appends, CRC32C and MD5 run **outside the write lock** into a *lane* Syrup it
  holds exclusively while it writes, and the lock is taken only to commit (idempotency and stall
  checks, precondition, HLC stamp, WAL append and memtable, or the part's manifest edit). The
  commit is the linearization point, so of two overlapping PUTs to one key the later commit wins,
  whatever order their bytes arrived in. Fencing is unchanged: only the WAL / manifest append
  publishes the bytes, with the owner's token. The precondition and stall checks also run once
  before any byte is written (under the read lock), so a PUT that would fail then writes nothing.
  **Lanes**: a finished write returns its lane to a per-partition pool of at most 4 idle lanes,
  so the next large write keeps filling it; a lane rolls at `syrupRolloverBytes` like the open
  Syrup. A partition therefore has at most one open Syrup, 4 idle lanes and one lane per large
  write in flight, and its Syrup count grows with bytes written (one per `syrupRolloverBytes`),
  not with the number of writes. Idle lanes are pinned like the open Syrup. The number of large
  writes in flight per partition (and so of lanes and 1 MiB chunk buffers) is bounded by the node's
  request concurrency: `server.handler.threads` for buffered requests, plus at most
  `streamed.uploads.max.open` (256) open streams per node.
- **streamed put / part** (#248): a body larger than one frame arrives as `STREAM_BEGIN` (key,
  the PUT fields including the standard object headers, or `uploadId`/`partNumber`), `STREAM_APPEND`s (byte offset + at most one frame of data,
  4 MiB from the client by default) and `STREAM_COMMIT` (total length), or `STREAM_ABORT`. The
  owner keeps one `StagedWrite` per stream (`StreamedUploads`, at most `streamed.uploads.max.open`
  (256) per node, aborted after `streamed.uploads.idle.timeout.millis` (5 minutes) idle; exported
  as `candybox_upload_streams_*` metrics). Appends and the final chunk
  write do not take the partition write lock (#275): the stream's Syrups are pinned through the
  open write, and its calls serialize on the stream. (Releasing a stream, on abort or engine close,
  waits under the write lock for at most one in-flight chunk append.) Whole 1 MiB chunks are
  written as they arrive;
  a remainder under one chunk waits in memory,
  so every chunk but the last is full and the object reads and range-reads like a single PUT. A
  stream writes to a lane it holds exclusively (`SyrupManager.newStagedStream`, rolled at the usual
  size cap), not the shared open Syrup, so interleaved writes cannot split it: it has one segment
  per Syrup it fills, like a buffered put, and a multipart locator of streamed parts stays within
  the 256 KiB cap at 10,000 parts. A committed stream returns its lane to the pool; an aborted one
  closes it. The
  client sends a partial append after 30 s, so a slow source does not hit the node's idle
  timeout.
  The running CRC32C and MD5 cover the whole body. Commit is the ordinary put (precondition,
  HLC, WAL, memtable) or part upsert (manifest edit) under the write lock. While open, a stream's
  Syrups count as referenced (`referencedSyrups`, `heldSyrups`), recorded before the first chunk
  goes to each. Every flush (including one with an empty memtable, such as the best-effort flush
  before a planned handover) records the Syrups of open writes and idle lanes in the live set, and
  the commit or abort that ends a write hands its Syrups to the next flush, so after an abort, a
  failed commit or an idle expiry they are ordinary orphan candidates. A stream is bound to the engine, Box, key and
  principal that opened it; an append at the wrong offset, a commit of the wrong length, or a
  request after a handover (a new engine) aborts it, and the client gets the retriable
  `UnknownStream` error. Streams are in memory only, so a node restart loses them; their bytes are
  unreferenced, like those of a put that failed midway.
- **delete**: stamp HLC → write a DELETE tombstone the same way.
- **flush**: seal the memtable into a new L0 SSTable, record referenced Syrups + the rotated WAL id in
  one `ManifestEdit`, open a reader for the new table. Handover flushes a non-empty WAL replay the
  same way (§7).
- **get/head**: resolve the key to the highest-HLC locator across the memtable and the overlapping
  SSTables at every level (range + bloom pre-filter); a point tombstone, a covering **range tombstone** newer than
  that locator, or absence ⇒ `CandyNotFound`. `getCandy` then streams bytes from Syrups and validates
  each part's crc32c.
- **list / scan**: per partition, a `MergingIterator` over the memtable + SSTables (LWW, tombstones
  suppressed), driven by a `ScanQuery` — an optional `[start, end)` window, optional prefix,
  **forward or reverse** direction, page size, and a continuation cursor (`lastKey`, exclusive in
  the scan direction). Keys covered by a newer range tombstone are suppressed too (the union of
  range tombstones across the memtable and all SSTables is gathered per scan; they are few). With
  an optional **delimiter**, a key containing it after the prefix rolls up into a common prefix that
  counts as one row, and the merged iterator seeks in place past the rest of that prefix. An
  SSTable source reads a block only when the target lies past the one it has loaded, so a
  directory listing visits O(directories) rows and never reads more blocks than a flat walk. The
  **client scatter-gathers** every partition for each page and merge-sorts by key, de-duplicating
  common prefixes (hash partitioning spreads one over many partitions); the `lastKey` cursor still
  works because every partition is re-queried past it. A cursor equal to a common prefix resumes
  past every key under it.
- **deleteRange**: stamp one HLC and append a single `RangeTombstone` `[start, end)` to the WAL +
  memtable — an O(1) delete of the whole interval *per partition* (the client fans the request out;
  idempotent to retry, not atomic across partitions). Shadowed keys are reclaimed lazily at
  compaction. Either bound may be unbounded; `deleteRangeByPrefix` maps
  `prefix → [prefix, prefixSuccessor)`.
- **copy / rename**: when source and destination hash to the **same partition**, write a fresh PUT
  at the destination reusing the source locator's *parts* verbatim (zero byte copy and zero locator
  rebuild — a multipart source becomes a multipart-shaped copy); `rename` also tombstones the
  source. Both commit atomically under the partition owner's write lock (same Box only). Several
  keys may share one segment set safely because GC reference-counts Syrups by actual `SegmentRef`
  (§9). **Cross-partition** copy/rename is **zero-copy too**: the source partition's owner
  (`GetCandyLocator` / `PrepareRename`) stashes the resolved `CandyLocator` in coordination
  (`boxes/<box>/partitions/<p>/relays/<token>`) and hands the client only the token; the destination
  owner (`ZeroCopyPut`) reads that relay — so the parts and a rename's ACL it writes never pass
  through the client — and writes a destination locator reusing the very same Syrup segments. No
  object bytes are ever moved or re-stored. A relay is bound to the requesting principal. An
  unclaimed relay is consumable within half of `rename.intent.abandon.millis` and may be reaped
  past the full window. Claiming it races expiry by CAS; a claimed relay never expires and pins
  the bytes until destination reference publication and, for rename, source acknowledgement. Source READ authorization checks the ACL of the exact locator being
  read, copied, or relayed, in union with Box READ permission. For local copy, part-copy, and rename,
  the engine checks the resolved source ACL before changing state under its write lock. A relay is
  a bounded capability for that authorized version: later ACL revocation or source overwrite cannot
  expose a newer version, while the already authorized version stays consumable until relay expiry.
  Undecodable relays use the coordination backend last-write time
  for reaping, preserving the full window for consumers that understand newer formats. If that
  metadata is unavailable, reaping fails safe. Pending relays are bounded per node in bytes
  (`zero.copy.relay.budget.bytes`) and per partition in count (1024). This is safe because the blob layer is physically global (a `SegmentRef` resolves bytes
  by `syrupId` alone, no partition scoping) and because **Box-global GC** (§9) keeps a Syrup alive
  while *any* partition references it. A cross-partition `rename` is still copy-then-delete across
  two owners, but now **eventually atomic**: the source owner records a durable rename intent (§5),
  preparation creates a pending rendezvous decision before exposing its intent. The destination
  commits its PUT and completion receipt in one WAL entry, publishes its refs, then CAS-advances
  the decision to committed. Recovery checkpoints receipts across flush/WAL rotation and
  maintenance republishes uncommitted decisions without a client retry. Publication only updates
  an existing decision; a delayed request or stale receipt snapshot cannot recreate a cleaned
  decision. Marker format v3 adds a reserved state (v2 added prepared); older committed markers
  remain decodable. The source owner — via
  `CompleteRename`, maintenance, or handover — validates its durable intent against the marker and
  conditionally tombstones only the captured source HLC. It durably acknowledges that deletion in
  the marker before clearing the intent. A later source re-PUT survives. Destination maintenance
  then removes the receipt (first rotating away its WAL record), relay/pin, and marker, in that
  order; interrupted cleanup resumes even when the receipt or relay has already disappeared.
  Recovery of a fenced attempt serializes receipt-absence checks with destination admission.
  It CAS-releases only the captured reservation back to prepared; it never deletes the logical
  decision. Every new destination append refreshes the reservation version, including when it was
  already reserved, so stale cleanup cannot release a newer generation's reservation.
  Retries compare the stable token/incarnation/source HLC/destination identity, not the random
  relay attempt; cleanup releases every relay attempt for the acknowledged rename.
  Source preparation and retirement serialize per source engine; maintenance revalidates stale
  intent snapshots. Before WAL append, the destination CAS-reserves the logical decision under
  its engine lock. Source abort CAS-deletes only an unreserved prepared decision, so a fresh
  retry cannot commit through an abandonment snapshot. Source timeout alone cannot abort a claimed transfer. Only CAS removal of an unclaimed relay,
  or a newer destination owner fencing/recovering the old WAL and finding no receipt, proves
  abort; otherwise the intent and pin remain pending. A reader may temporarily see both keys.
  Eventual convergence requires participant recovery and successful maintenance/coordination;
  it never depends on a live original client or on guessing an uncertain outcome from elapsed time.
- **range get**: `getCandyRange(key, firstByte, lastByte)` over HTTP `Range: bytes=…` semantics
  (inclusive on both ends). Prefix-sums the part lengths to find the first/last parts, then indexes
  into chunks by `byteWithinPart / part.chunkSize`. Chunks at the slice boundary are read whole —
  the per-chunk CRC still validates — and trimmed before emission. The S3 gateway returns 206 for
  a satisfiable single interval, open-ended range, or suffix range. It rejects multiple ranges
  and returns 416 for an unsatisfiable range. With no recognized range, it returns a full 200.
- **multipart upload**: `CreateMultipartUpload(key, contentType, userMetadata) → uploadId`,
  `UploadPart(uploadId, partNumber, body) → partCrc`, `CompleteMultipartUpload(uploadId, parts) →
  metadata`, `AbortMultipartUpload(uploadId)`, plus `UploadPartCopy` (same-Box only) and
  `ListMultipartUploads`/`ListParts`. In-flight state lives in the manifest's `multipartUploads`
  section (see §7), so it is fencing-gated, replayed on handover, and pins its parts' Syrups via
  the existing reference-count walk. Under the partition write lock, `Complete` validates the
  ordered parts and checksums, appends the assembled locator to the WAL, removes the upload in a
  fenced manifest edit, then applies the locator to the memtable. A part's Syrups join the live set
  in its `UploadPart` edit. Replaced parts and aborted uploads enter the pending-orphan path for
  GC. The compaction/GC worker aborts uploads older than `multipart.upload.ttl.millis` (default
  7 days).
  `ListMultipartUploads` orders by `(key, uploadId)` (key in UTF-8 byte order), not by initiation
  time as S3 does, so each partition's page and the client's merge agree on one total order.
- **UploadPartCopy source ranges**: S3 requires the source to exceed 5 MiB. The gateway sends an
  exclusive source-size bound to the source owner. Both same-partition copy and cross-partition
  range reads check the resolved locator before range validation or mutation. Constrained
  `UPLOAD_PART_COPY` and `RANGE_GET_CANDY` use request body v2. Native requests without the
  predicate keep body v1 encoding. Older nodes reject body v2, so upgrade nodes before gateways
  that send the predicate.
- **Conditional writes** (`CandyPrecondition`, S3 `If-Match` / `If-None-Match` and the
  `x-amz-copy-source-if-*` headers): the precondition travels with the request and the key's
  owner evaluates it against the live locator under the same engine write lock that commits the
  write. A small PUT checks it before any Syrup bytes are written; a large or streamed one (§6
  put) checks it once before writing and again in the commit, so a write that loses a race
  leaves only orphaned bytes. Check and commit are therefore atomic per key; there
  is no gateway-side read-then-write, so no check/commit race exists and the gateway never needs
  `409 ConditionalRequestConflict`. A fenced owner whose stale view passes the check still cannot
  commit (its WAL append fails). Entity tags are content tags of the kind the object's locator
  carries, the same value the gateway renders as the ETag: the stored MD5 ETag `(md5,
  multipartCount)` (`multipartCount` is 0 for a single PUT, N ≥ 1 for a multipart upload), or, for
  an object written before ETags were stored, `(etagCrc32c, partCount)`. A tag only matches an
  object of its own kind, so an overwrite with identical bytes keeps its tag, while a legacy
  object's CRC tag stops matching once it is rewritten with an MD5 ETag. For legacy objects
  `If-Match` is a 32-bit check: a different version with the same CRC32C (unlikely by chance,
  but constructible, since CRC is linear) passes it. On the wire every listed tag is preceded by
  a tag-kind byte: `0` = CRC32C content tag (`int crc32c`, varint part count), `1` = MD5 ETag
  (`bytes md5` of 16 bytes, varint multipart count). A node rejects an unknown kind, so a node
  that predates kind 1 rejects a conditional request carrying an MD5 tag: start upgraded
  gateways only after the nodes. Tombstoned or range-deleted keys are absent. `If-Match` takes
  precedence over `If-Unmodified-Since` and `If-None-Match` over `If-Modified-Since`
  (RFC 9110 §13.2.2); dates compare at whole seconds. PUT, DELETE and `CompleteMultipartUpload`
  check the target key; a same-partition copy checks source and destination in one locked step;
  a cross-partition copy checks the source on the source owner when it resolves the relayed
  locator (the exact version copied) and the destination on the destination owner in
  `zeroCopyPut`, which releases the claimed relay at once when the check fails because nothing
  was appended. A rename relay is never claimed by a conditional put (renames commit
  unconditionally), so such a request fails instead of dropping its condition. `UploadPartCopy` checks the source version it reads (the cross-partition
  fallback sends the condition with its range read). A failure is `ErrorResponse` type
  `PreconditionFailedException`, message prefixed `ABSENT:` (an `If-Match` on a missing key) or
  `MISMATCH:`; nothing is written and an open multipart upload stays open. Requests carrying a
  precondition use request body v3 (the v1 fields, then for `RANGE_GET_CANDY` /
  `UPLOAD_PART_COPY` the source-size bound, then the encoded precondition(s)); unconditional
  requests keep v1/v2. Older nodes reject v3 as an unsupported body version instead of ignoring
  the condition, so upgrade nodes before gateways; rolling a node back breaks conditional
  requests only (with an error), never silently.
- **Metadata-replacing copy** (S3 `x-amz-metadata-directive: REPLACE`): a copy may carry a
  replacement content type and user metadata, which the destination locator takes instead of the
  source's. It still reuses the source's parts, so no bytes are rewritten, and preconditions are
  evaluated as for any copy. Only such a copy may name its own source key: it appends a new PUT
  locator over the same parts for that key, which is an in-place metadata update. The shadowed
  version references exactly the same Syrups, so compaction dropping it orphans nothing (§9
  recomputes references from the live tables). Like any copy, the result belongs to the requester
  and gets the requester's ACL. A rename never takes a replacement. A cross-partition copy sends
  the replacement with `ZERO_COPY_PUT`, and the destination owner size-checks it before claiming
  the relay. Copies carrying a replacement use request body v4 for `COPY_CANDY` / `ZERO_COPY_PUT`
  (accepted for no other opcode). That is the v3 layout, with both precondition slots always
  written (as `NONE` when absent), followed by the nullable content type and the user metadata.
  So one version fixes the layout for every combination of precondition and replacement. Copies
  without a replacement keep v1/v3, byte-identical to before. Older nodes reject v4 as an
  unsupported body version instead of silently keeping the source's metadata. **Upgrade order:**
  upgrade every node before any gateway or client that sends a REPLACE copy. **Rollback:** do not
  roll nodes back to a version without v4 while such gateways run. If you do, REPLACE copies fail
  with an error response, never with a false success; plain copies are
  unaffected.
- **Standard object headers** (#244): `PUT_CANDY` and `CREATE_MULTIPART_UPLOAD` may carry the
  object headers stored in locator field 2 (§2), and a `MetadataReplacement` carries replacement
  headers too. They use request body v5, accepted only for `PUT_CANDY`, `CREATE_MULTIPART_UPLOAD`,
  `COPY_CANDY` and `ZERO_COPY_PUT`: a put's v3 layout (precondition slot always written) then the
  headers; a multipart create's v1 layout then the headers; a replacing copy's v4 layout then the
  replacement headers (possibly none). A put or create without headers keeps its earlier version,
  byte-identical to before. **Every** replacing copy is now v5, even without headers, because a node
  that predates headers keeps field 2 as an opaque extension, so on a v4 replacing copy it would keep
  the source's headers; v5 makes it fail instead. Nodes still accept v4 replacing copies from older
  gateways and treat them as clearing the headers. `RESPONSE_HEAD` (head, copy, rename, completion)
  appends the headers as an optional trailing field, which older decoders ignore and whose absence
  decodes as none. A committed locator relay appends them likewise. The owner rejects headers over
  8 KiB with `LimitExceededException` before writing. **Upgrade order:** nodes before gateways.
  An older gateway against new nodes never sends headers; a new gateway against an older node
  serves objects without headers, and its puts/creates with headers and all its REPLACE copies
  fail with an unsupported-body-version error (never a silent drop). **Rollback:** a node binary
  that predates this change still reads locators with field 2 (keeping it opaque, so GET/HEAD
  through it omit the headers), but cannot recover a partition whose current manifest holds a v9
  edit, which exists only while a multipart upload created with headers is in flight (or until the
  next checkpoint after it completes or is aborted). The failure is loud and loses nothing. Roll
  back in this order: gateways first (no new header-carrying uploads), then complete or abort such
  uploads, then rolling-restart the upgraded nodes so each partition re-checkpoints between upgraded
  owners (a handover writes a fresh manifest, v8 when no header- or tag-carrying upload is left),
  then roll the nodes back (OPERATIONS.md). A node
  logs at INFO when it writes or replays a v9 manifest edit. Header values containing a control
  character other than tab are rejected (`ValidationException`) before they are stored.
- **Object tags** (#250): `PUT_CANDY` and `CREATE_MULTIPART_UPLOAD` may carry the tag set stored
  in locator field 3 (§2), and `COPY_CANDY` / `ZERO_COPY_PUT` may carry replacement tags
  (`x-amz-tagging-directive: REPLACE`, independent of the metadata replacement). They use request
  body v6, accepted only for those four opcodes and `STREAM_BEGIN`: a put's or create's v5 layout (headers always
  written) then the tags; a tag-replacing copy's v1 fields, its precondition(s), a `bool` for the
  optional metadata replacement (in the v5 encoding), then the replacement tags (possibly none). A
  request without tags, and a copy that keeps the source's tags, keeps its earlier version. A
  tag-replacing copy is v6 even when it clears the tags, because a node that predates tags keeps
  field 3 opaque and would keep the source's. `RESPONSE_HEAD` appends the tags after the headers as
  an optional trailing field (older decoders ignore it; its absence decodes as none), and a
  committed locator relay appends them likewise. A streamed PUT's `STREAM_BEGIN` with tags is v6
  as well (its v1 layout, then the tags), so a node with streamed uploads but no tags rejects it.
  A new opcode `SET_CANDY_TAGS` (68; Box `WRITE`,
  like a put) carries `box | key | tags` and answers `OK` (PutObjectTagging, and
  DeleteObjectTagging with an empty set); GetObjectTagging reads the tags from `HEAD_CANDY` as the
  gateway's service principal; the gateway authorizes it first with bucket `READ`, or the object's
  owner or a `READ_ACP` grant (an object `READ` grant such as public-read is not enough, as in
  AWS's ACL mapping). A native client with `READ` sees the tags in its HEAD response. The owner rejects an invalid tag set with
  `ValidationException` before writing. **Upgrade order:** nodes before gateways. An older gateway
  against new nodes never sends tags (it answers `?tagging` with 501); a new gateway against an
  older node serves objects without tags (GetObjectTagging returns an empty set and HEAD/GET no
  `x-amz-tagging-count`), its puts/creates with tags and tag-replacing copies fail with an
  unsupported-body-version error, and its Put/DeleteObjectTagging fail because the older node does
  not know `SET_CANDY_TAGS` and closes the connection: a request error, never a silent drop.
  **Rollback:** as for headers, an older node keeps field 3 opaque and preserved, but cannot
  recover a partition whose current manifest holds a v10 edit (a multipart upload created with
  tags, in flight or not yet re-checkpointed); the same procedure applies (OPERATIONS.md), and a
  node logs at INFO when it writes or replays a v9+ edit.

The merged read path spans **all levels** (L0 plus the compaction-produced L1+); within a level keys
are non-overlapping, while L0 tables may overlap, so L0 is consulted table-by-table. Under
write-stall (too many L0 SSTables, `l0StallThreshold`) writes return a retriable `BUSY`, the
dedicated `RESPONSE_BUSY` opcode.

## 7. Manifest, fencing & ownership

The manifest is an **append-only metadata ledger**; a partition's manifest has exactly one writer
(the partition's owner). `ManifestLog` appends serialized edits; `Manifest` keeps an in-memory
`ManifestState` in lock-step (append durably, then advance state). Handover (`Manifest.recover`):

1. **recover-open** (fence + seal) the prior manifest ledger;
2. replay its edits to rebuild `ManifestState`;
3. open a **fresh** manifest ledger (a sealed BK ledger can't be appended) and seed it with a
   self-contained checkpoint of the recovered state.

`BoxEngine.recover` then recover-opens and replays the prior WAL, observes the HLC high-water (§3),
and commits one edit that rotates to a fresh WAL and supersedes the prior WAL and manifest. If the
replay is non-empty, the same edit adds it as an L0 SSTable, so the replayed writes never live only
in the new owner's memtable, where a second handover before a flush would lose them (#63).
Recovery failure before publication leaves the prior pointer available for the next attempt. If
the publication result is ambiguous, the successor reads whichever pointer committed (§7b).

The ZK pointer to the current manifest ledger advances by **compare-and-set on the expected
pointer version and current lease record** (§7b). Every state-mutating append carries the owner's
**fencing token** (a counter stored in the lease record, bumped on each fresh acquisition).
Recover-open fences the former owner's appends, as tested by
`ManifestTest.fencedOwnerCannotCommitFurtherEdits`. The pointer and lease
live in the `CoordinationService` SPI: an in-memory fake that models lease expiry, supersession, and
CAS conflicts (so these tests are not vacuous — `InMemoryCoordinationServiceTest`), and the real
`ZooKeeperCoordinationService`. Both run the shared `CoordinationServiceContract` (as a
`*ContractTest` against the fake and a `*ContractIT` against a live ZooKeeper), so the fast tests are
a faithful stand-in. `PartitionOwnership` (server) ties the lease, fencing token, and manifest
pointer together for one partition; `CandyboxNode.createBox` (descriptor + all partitions on the
creating node) and `openPartition` (per-partition failover/handover) are the take-ownership entry
points, with a background heartbeat renewing leases within the TTL.

The coordination layout:

```
boxes/<box>/meta                      immutable BoxDescriptor (partition count, incarnation, namespace-managed flag)
boxes/<box>/partitions/<p>/owner      partition p's ownership lease (fenced, TTL'd)
boxes/<box>/partitions/<p>/manifest   base manifest pointer (versioned CAS)
boxes/<box>/partitions/<p>/manifest/incarnations/<id>
                                      incarnation-specific manifest pointer (used with allocation enumeration)
boxes/<box>/partitions/<p>/refs       partition p's published held-Syrup set (Box-global GC, §9(f))
boxes/<box>/renames/<token>           cross-partition rename commit/ack marker (§6); removed after receipt/relay cleanup
cluster/balancer                      the balancer's coordinator-election lease
cluster/assignment                    the desired partition→node assignment table (versioned CAS)
members/<nodeId>                      membership (advertised host:port); ephemeral, session-bound
```

ZooKeeper lease handles answer `isValid()` locally: acquisition/renewal starts a monotonic
TTL budget before metadata I/O, subtracting a 5% safety margin capped at 100 ms (at least
1 ms). The stored wall-clock expiry is an additional upper bound. Failed/ambiguous renewal,
release, and service close invalidate the local grant. This removes per-request and per-owner
maintenance validity reads; renewal and balancer enumeration still perform metadata I/O.
Supersession may be detected at the next renewal or local deadline, so positive local validity
never replaces durable fencing. Existing clock-skew-sensitive wall-clock takeover semantics
are unchanged; watches and unchanged-version takeover observation remain future work.

BookKeeper stores retain an LRU of up to 128 passive read handles. Each `openLedger` returns
an independently closeable borrowed view; eviction removes the cache reference, while active
borrowers retain the physical handle until their last close. Reads, physical opens and closes occur
outside the global cache lock; simultaneous misses coalesce behind a per-ledger open monitor.
Invalidation also prevents an in-flight open from repopulating the cache with an obsolete view.
Recover-open always fences through a fresh backend open, and invalidates a cached passive view;
delete and read failures also invalidate cached views. Store close releases idle cache resources
and retires active views. Active-Syrup reads continue fetching known entry IDs directly from
bookies. Explicit tail/sealed queries refresh metadata for a previously active handle so delayed
close notifications cannot hide the final entry; sealed metadata supplies the authoritative final
tail, while active LAC is read from bookies. Ordinary known-entry Syrup reads never query this
metadata. Once sealed, tail/sealed queries use the immutable cached metadata. No record formats or
configuration change; upgrades and rollback need no migration.

### 7a. Partition balancing (elected coordinator)

`PartitionBalancer` runs a round on every node (`balancer.interval.millis`; 0 disables). Whichever
node holds the `cluster/balancer` lease is the **elected coordinator**: it enumerates every
`(box, partition)` (via `CoordinationService.children` + descriptors) and the live members, computes
a target assignment, and CAS-publishes it at `cluster/assignment`. Fairness has two levels: each
member holds at most ⌈partitions/members⌉ partitions in total **and** at most
⌈boxPartitions/members⌉ of each Box. Both always hold at once: each member gets a **quota** per Box
of ⌊boxPartitions/members⌋, and each Box's `boxPartitions mod members` remainder partitions go to
distinct members, at most ⌈remainders/members⌉ per member. Remainders go first to members that
already hold one, and a small augmenting-path matching completes the assignment. The computation is
**sticky** (a live owner keeps its partitions of a Box up to its quota, so a cluster within both
bounds is a fixed point and nothing moves), **failover-eager** (unowned partitions, such as a dead
node's, go to the members furthest below their quota without limit; a holder that left membership
keeps its partitions until its lease lapses), and **rate-limited** (at most
`balancer.max.moves.per.round` partitions are taken away from live owners per round, so a node join
migrates load gradually). The per-Box level is what spreads a **new Box**: `createBox` makes the
creating node the owner of every partition (so the Box serves at once), and on a cluster already
balanced by total count a per-node bound alone would leave the Box there. The per-Box quota instead
moves all but ⌈boxPartitions/members⌉ of them off the creator over the next rounds, for example 3/3/2
for 8 partitions on 3 nodes, within a few rounds at the default move limit (5 moves at 4 per round). Every node — coordinator
or not — then converges on the table: partitions assigned elsewhere are released after a
**pre-handover flush** (shrinking the next owner's WAL replay to ~nothing), and partitions assigned
to it are acquired once their lease is observed free. The table is advisory: safety always rests on
the per-partition fenced lease, never on the balancer. Each round also sweeps locally owned
partitions whose Box descriptor is gone (the convergence path of a force `deleteBox` issued
elsewhere). Requests that land on the wrong node get `RESPONSE_MOVED` naming the partition's
current owner, and the client re-routes. If no node holds the lease (a handover gap), the node
answers `RESPONSE_UNAVAILABLE` and the client retries with bounded backoff; `NOT_FOUND` always
means the Box or key is really gone.

### 7b. Ownership during slow recovery

The node's lease registry contains both recovering and serving partitions. Acquisition registers
before any replay, fencing, or checkpoint I/O. The existing node heartbeat renews this registry;
there are no per-partition schedulers and no registration transfer when recovery succeeds. Failed
renewal cancels the acquisition permanently, even if the renewal's remote outcome is unknown.
Recovery checks cancellation before publication and serving, closes local handles after blocked I/O
returns, and unregisters on failure. Cancelled acquisitions leave the renewal set but remain in the
cleanup registry until released; same-node retry closes the old engine before reacquisition.
Shutdown cancels and closes registrations, including in-flight recovery.

Manifest publication uses `CoordinationService.compareAndSetWithLease`: ZooKeeper checks the lease
record's data version and creates/CAS-updates the pointer in one transaction; the fake checks both
under one monitor. The operation first verifies the expected live fencing token. Renewal and
publication on a registration are serialized, avoiding conflicts with its own heartbeat. An epoch
change or release between that read and the transaction changes the lease version, rejecting the
entire publication even if the pointer has not yet changed. Pointer conflicts also reject the whole
transaction. BookKeeper recover-open fencing remains mandatory.

Wall-clock expiry alone is not a ZooKeeper transaction predicate. If execution pauses after the
lease read until after its TTL, publication can still commit only if the checked lease version has
not changed. This is safe: a successor acquisition serialized before publication invalidates the
check; acquisition serialized afterward must read the newly committed pointer before fencing and
replaying. The expired recoverer cannot serve because engine access rechecks the lease. A late
publication therefore cannot overwrite a successor's recovery source. A lost transaction response
may mean publication committed; local handles are closed but allocated ledgers are never deleted
on this error path, so the next owner can recover whichever pointer actually committed.

## 8. Compaction model

`CompactionStrategy` is a pluggable SPI (Cassandra-style) with **LevelDB-style leveled compaction** as
the default (`LeveledCompactionStrategy`): L0 is scored by **file count** — reaching the trigger
count merges all L0 (+ overlapping L1) into L1 — while each level L≥1 has a **byte budget**
(`levelBaseBytes × levelMultiplier^(L-1)`, defaults 10 MiB × 10); the level most over budget has one
table (+ overlapping L+1) merged into L+1. That table is one holding range tombstones if there is
one, else the one with the fewest overlapping L+1 bytes per byte of its own (RocksDB's
`kMinOverlappingRatio`), so a compaction rewrites a bounded slice of the next level, not all of it.
Overlap is judged on each table's span: its point keys plus the keys its range tombstones cover. The `Compactor` opens the inputs, merges by LWW, and writes the result
as key-disjoint output SSTables. It starts a new table after `compaction.target.file.size.bytes`
(default 8 MiB) of data, or earlier if the bloom filter or index would pass 1 MiB, which keeps every
block within one BookKeeper entry; an oversized range-tombstone block fails the compaction with a
clear error. It then returns the `ManifestEdit` to commit. Outputs use the
Box's configured `SSTABLE` quorum and ledger metadata, the same as flushes. `CompactionService`
(server) runs one step end-to-end; `CandyboxNode` drives it on a background worker (`compactionIntervalMillis`), running
a **bounded** number of passes per owned partition per tick so one partition can't starve the others, then a GC
pass (§9). The commit is **fencing-gated** by the manifest, so a partition whose ownership was lost
mid-round fails its commit (`FencedException`) and is skipped — a zombie owner cannot corrupt state.
Distributed *cross-node* scheduling (claiming work via ZK task leases so compaction can run off the
owner) is still **TODO(phase-3)**; today each owner compacts its own Boxes in-process. Covered by
`CompactionTest` and the end-to-end `CompactionGcCycleIT`.

**Tombstone-drop rule** (LevelDB + late-write window): a DELETE is dropped only when the compaction is
at the **bottommost** level holding overlapping data **and** the tombstone is older than the configured
GC grace; otherwise it is preserved. Dropping early would resurrect deleted Candies. The same rule
governs **range tombstones**: the compactor collects them from all inputs and carries them forward,
except an aged one at the bottommost level, which is dropped. An aged range tombstone is still kept
while an L1+ table outside the compaction overlaps its range and may hold an older point (its
`minPointHlc` is older than the tombstone, or unknown for a table recorded before v5), because that
point must stay shadowed. With span-based input selection a covered older point can only survive
from history written before v5; the check is conservative, so a table that straddles the range with
older points only outside it also delays the drop until that table is compacted down. L0 tables are
always newer than L1+ data, so they never block the drop.
Any point covered by a newer range tombstone among the inputs is dropped at any level, since the
tombstone either still shadows older copies or has nothing left to shadow. Carried range tombstones
are split across the outputs: each output keeps the part inside its slot of the key space (from its
first key up to the next output's), so a tombstone travels with the points it covers and its span
pulls the deeper tables it covers into the next compaction. Covered by `CompactionTest` and
`BoxEngineCompactionTest`.

## 9. Garbage collection (`GarbageCollector`, server)

Reference-counted GC of obsoleted ledgers, run by **each partition's owner against a committed
manifest snapshot** (never a stale tail), gated on the owner's fencing token, after a grace period
(`ledgerGcGraceMillis`, Pulsar-style — a margin for in-flight readers / continuation tokens), driven
on the same background worker as compaction (§8). Every ledger that leaves the committed state enters
the manifest's **pending deletes** (stamped with when it left) in the same fenced edit that drops it,
and is whole-ledger-deleted via `LedgerStore.deleteLedger` once past the grace period. It leaves the
set, by another fenced edit, only after the delete succeeded (a missing ledger counts as gone), so a
failed delete is retried and a new owner inherits whatever the prior owner had not yet deleted:

- **SSTables** removed from the manifest by a committed compaction;
- **Syrups** no longer referenced by any SSTable, the memtable, an in-flight multipart upload, the
  open write Syrup, or an open staged write (a streamed upload, or a large PUT / part writing
  outside the write lock) — claimed from the live set into the pending deletes. Each flush adds
  every Syrup created since the previous one to the live set, including those of open staged
  writes and idle lanes (a flush with an empty memtable records them with a plain `addedSyrups`
  edit), so one whose Candies were all superseded before the flush, or that a failed write left
  behind, is still seen. A staged write still open when its owner crashes or loses the partition
  is therefore reclaimed by the successor if a flush ran after its Syrup was created (a planned
  handover flushes first); otherwise only the allocation-enumeration backstop (§9a) reclaims it.
  Like the open write Syrup, an **idle lane** stays pinned (and open) until it rolls at
  `syrupRolloverBytes` or the engine closes, so the dead bytes of deleted Candies in it (and the
  bytes of aborted writes) are reclaimed only after that: per partition this holds back at most
  4 lanes' worth (up to 4 × `syrupRolloverBytes`, 4 GiB by default) beyond the open Syrup;
- **WAL** ledgers rotated out at flush, whose mutations are now durable in an SSTable;
- at handover, the prior owner's **manifest** ledger and its **WAL**. A non-empty WAL replay is
  flushed to an L0 SSTable in the same edit that rotates to the new WAL, so the replayed writes never
  live only in the new owner's memtable (else a second handover before a flush would lose them). Both
  enter through the new manifest, so they are only deleted if the manifest pointer moves to it.

The detailed rules:

- (a) the claim and forget edits are fenced, the physical delete is not: a deposed owner may still
  delete, but only ids in its committed pending set, which is a subset of every successor's (state
  advances only on an acked append, and recover-open includes every acked entry). An id leaves the
  set only after its delete succeeded, and enters it only once nothing uses the ledger, which must
  stay true for good (a trivial-move compaction re-adding a table id would break it);
- (b) a tombstone may be dropped only under the bottommost + time-bound rule (§8);
- (c) orphaned-Syrup GC is driven by per-SSTable referenced-Syrup tracking plus an in-memory
  **pending-orphan list**, recomputed from the live set at flush and on handover. Ledgers that no
  manifest ever recorded can be reclaimed by the opt-in allocation-enumeration backstop (§9a)
  when their allocation epoch is retired and their identity and liveness can be verified;
- (d) **whole-Syrup reclamation**: BookKeeper deletes whole ledgers. A single live segment pins
  its Syrup until every segment in it is dead. This policy can retain dead bytes in partially
  live Syrups;
- (e) **shared segments from copy/rename**: orphan detection counts Syrup references by actual
  `SegmentRef`s across the manifest's SSTables and the memtable, so several keys pointing at one
  segment set (a `copyCandy`, or the in-flight state of a `renameCandy`) keep that Syrup live until
  *all* of them are gone — no per-key refcount table is needed. A range tombstone holds no segments,
  so a Candy it shadows is reclaimed only once compaction drops the covered point locator (as with a
  point delete);
- (f) **Box-global GC** (what makes cross-partition zero-copy safe): a destination partition can now
  reuse a source partition's Syrup segments (§6), so within-manifest reference counting is
  generalized Box-wide. Each partition owner publishes its held-Syrup set (below) to coordination at
  `boxes/<box>/partitions/<p>/refs`; a partition's GC skips any Syrup a sibling partition
  still holds (references, or released less than `ledgerGcGraceMillis` ago), so a
  Syrup is physically reclaimed only once **no** partition of the Box references it. Because a
  zero-copy put can point a partition back at a Syrup it already counts as a pending orphan, orphan
  tracking is not monotonic: a re-referenced Syrup leaves the pending set (its grace period restarts
  in that partition if it is orphaned again), and GC claims Syrups through one write-locked step that
  re-checks the partition's own references before dropping them from the live set. Several
  partitions can track one Syrup as a pending orphan, each with its own timestamp, so the published
  set holds a partition's references plus its pending orphans younger than the grace period: a
  sibling's older timestamp cannot cut the grace short after this partition's last reference (#66).
  A zero-copy put's Syrups are also held from the put until the next flush stamps them, so a
  reference that never reaches an SSTable still gets its own grace period. Stamps live only in
  memory: a new owner re-stamps every unreferenced live Syrup at recovery, and a dead owner's last
  published set stays in place until the new owner publishes, which only delays reclamation. Only
  the claimed Syrups are deleted. A pending locator relay also pins its Syrups, so a source deleted
  and compacted before its relay is consumed cannot leave the destination dangling: GC reads the
  published sets, then every relay of the Box, then the published sets again, retries unless no set
  changed in between, and claims only Syrups orphaned a grace period before that read (publishes
  compute the set after reading its version). A relay is re-checked against its source after it is
  written. Before appending a destination locator, the consumer **CAS-claims the relay** with its
  destination key, partition, Box incarnation and ownership fencing token. Expiry and claim contend
  on the same relay version: expiry winning rejects the consumer; a claim winning makes the relay's
  pin non-expiring.
  There is exactly one WAL-writing consumer. The order across coordination and BookKeeper is:
  **pending relay → CAS claim → destination WAL append → record committed result → publish destination
  refs → delete claimed relay**. This is not a transaction between ZooKeeper and the WAL: the durable
  claim protects the entire gap. Retries of a committed relay finish publication without writing
  another locator, so a delayed retry cannot resurrect bytes after the pin has gone.

  A failed/uncertain WAL append or committed-result write leaves the claim pinned. Only a newer
  destination ownership generation may reconcile it: recover-open fences and replays the prior WAL,
  then the new owner publishes its recovered refs before deleting the old claim. If the append was
  durable its bytes have transferred to those refs; otherwise the old writer is fenced and cannot
  resurrect them. GC maintenance runs this reconciliation. Source handover and elapsed time do not
  revoke a claim. A failed same-generation consumer can hold capacity until destination handover;
  retained claims count against the existing relay byte/count limits. Failed publication can be
  retried using the same committed relay, including after its original freshness window. A crash
  after publication but before relay deletion only retains an extra pin until retry or recovery.
  A recreated Box cannot reconcile another incarnation's claim. Deleted-incarnation claims are
  removed after the destination engine closes, or after the allocation registry fences/retires the
  matching destination writer epoch; this cleanup does not require a live Box descriptor. Missing
  fencing evidence retains the claim. Cleanup of an old incarnation never releases a new one's pin.
  Sibling partitions' published-set freshness still rides their maintenance and the GC grace period.
  An undecodable relay makes its Box skip Syrup GC until it is removed (#103).

  Relay format v2 stores this claim and committed result, while v1 remains readable as pending.
  Upgrade the whole cluster while stopped: older servers do not understand non-expiring claims.

The full compaction-then-GC cycle and opt-in allocation enumeration are covered by
`CompactionGcCycleIT`. Deleted-Box allocations carrying epoch tags are reclaimed after writer
admission closes and every admitted WAL/manifest is fenced; legacy ledgers remain held.

### 9a. Allocation-epoch enumeration

`ledger.enumeration.grace.millis` enables the backstop (default 0, disabled). It tags allocations
with Box incarnation, partition, and a durable allocation epoch. A live epoch protects all its
allocations, including when a writer pauses immediately after creating a ledger. Normal owner
rotation seals the old engine and recovers the authoritative manifest and WAL before publishing
a fresh pointer. The successor pins every recovery root before
retiring captured epochs with strictly lower lease fencing tokens. Same-token acquisitions
remain pinned until a genuine subsequent lease epoch; an older operation cannot retire a newer
owner merely because its allocation was delayed. Epoch retirement is independent of wall-clock
age. Failed pointer CAS outcomes never authorize retirement. Incarnation-specific pointer keys keep
old-generation pointer operations separate from a recreated Box's pointers.

A per-ledger coordination CAS serializes retention pins with permanent deletion claims. Backup and
relay pins are explicit durable roots. Imported zero-copy segments acquire destination-epoch pins
before their WAL append; the pin does not expire while that epoch could still append. Retiring a
destination requires recovery of its fenced WAL, so an interrupted transfer is either inherited as
a root or cannot subsequently commit. The original refs/relays/refs snapshot remains in place for
normal Syrup orphan claiming. Normal pending-delete GC also passes the retention CAS when enabled.
Enumeration requires a retired allocating epoch, a recognized matching identity, sufficient age,
and no active retention pins. Legacy or incomplete evidence is held. Claims and the enumeration
cursor survive coordinator handover, and failed physical deletes are retried. See the
[operations guide](OPERATIONS.md#ledger-enumeration-backstop) for upgrade, configuration, and
inspection details.

## 10. Size limits (configurable; enforced at client and node)

| Limit | Default | Where |
|---|---|---|
| `chunkSize` (Syrup entry payload) | 1 MiB | < BK max frame minus overhead |
| Max CandyKey length | 1 KiB UTF-8 | client + node |
| Box name | 3–63 chars `[a-z0-9-]` | `BoxName` |
| Max user-metadata total | 8 KiB | inside locator |
| Max CandyLocator serialized size | 256 KiB hard cap | `CandyLocatorSerializer` (room for 10k-part multipart) |
| Min multipart part size (except last) | 5 MiB | S3 parity; `multipart.min.part.bytes` |
| Max multipart parts per upload | 10,000 | S3 parity; `multipart.max.parts` |
| Multipart upload TTL | 7 days | sweeper auto-aborts; `multipart.upload.ttl.millis` |
| Max Candy size | unlimited (`maxCandySizeBytes=0`) | configurable |
| Max protocol frame | 16 MiB + 64 KiB | `FrameCodec`, rejected before allocation; 64 KiB reserved for metadata |
| S3 single PUT / part body | `s3.max-object-bytes` (5 GiB) | gateway; bodies over one frame are streamed in 4 MiB appends |
| Open streamed uploads per node | 256, aborted after 5 min idle | `StreamedUploads`; more are refused with `BUSY`; `streamed.uploads.max.open`, `streamed.uploads.idle.timeout.millis` |
| Concurrent streamed uploads per S3 gateway | 64 | `s3.streamed-uploads.max`; each on its own thread, more get `503 SlowDown` |
| Streamed upload body idle timeout (gateway) | 120 s | `s3.streamed-uploads.idle-timeout-ms`; `400 RequestTimeout` |

Per-role BK quorum (E/Qw/Qa) defaults: **WAL 3/3/2, Manifest 3/3/2, SSTable 3/2/2, Syrup 3/2/2**
(`QuorumConfig`).

## 11. Local decisions & rationale (`CandyboxConfig` defaults)

| Decision | Choice | Rationale |
|---|---|---|
| Serialization | Manual big-endian + LEB128 varints, version byte per record | Compact, dependency-free, forward-compatible, bounds-checked. |
| SSTable block→entry | One block per ledger entry; ~64 KiB block target; footer at LAC | Simple, lets the reader find the footer with no side metadata. |
| Bloom filter | 10 bits/key, k≈7, LevelDB hash | ~1% FPR; deterministic decode across nodes/arch. |
| WAL granularity | Per-partition | Matches single-owner-per-partition; simplest correct recovery unit. |
| Memtable structure | `ConcurrentSkipListMap`, LWW merge | Sorted, lock-free reads during the flush scan. |
| Manifest checkpoint | On handover (fresh ledger seeded with full-state checkpoint) | Bounds replay; aligns with "can't append a sealed ledger". |
| Memtable flush threshold | 4 MiB | Bounds WAL replay and L0 table size. |
| Syrup rollover | 1 GiB | Bounds per-ledger size; large objects span multiple Syrups. |
| L0 compaction trigger / stall | 4 tables / 12 tables | Trigger starts compaction; stall returns `BUSY` (must be ≥ trigger). |
| Leveled level base / multiplier | 10 MiB / 10× | LevelDB-style growing per-level byte budgets for L≥1. |
| Compaction output size | 8 MiB target; bloom/index ≤ 1 MiB | Bounds write amplification per compaction and keeps each meta block within one BookKeeper entry. |
| HLC logical width / skew bound | 32-bit logical; 5-min skew rejection | Overflow needs ~2.1e9 events/ms; bound stops a wild clock dragging us forward. |
| Ownership lease TTL / renew / fencing token | 10 s TTL; 3 s renew; monotonic per-resource counter stored in the lease record | Short TTL for quick failover; renew well inside it; strictly increasing tokens fence zombies. |
| Partitions per Box | 8 (fixed at create; `createBox` may override) | Spreads one Box's writes over up to 8 nodes while bounding per-Box engine cost (each partition is a full WAL/memtable/manifest). Immutable: re-hashing would re-home every key. |
| Balancer round interval / move rate | 5 s in shipped conf (0 = off, the unit-test default) / 4 moves per round | Frequent enough to converge quickly after joins/failures and to spread a new Box within a couple of rounds; the move cap keeps a node join from stampeding handovers (failover is never rate-limited). |
| Compaction + GC worker interval | configurable; 0 disables | Background maintenance cadence on the owner. |
| Tombstone-GC time bound | 24 h | Covers in-flight late writes before a delete is reclaimable. |
| Ledger-GC grace | 5 min | Margin for in-flight readers / continuation tokens before a physical delete; also gates Box-global GC (§9(f)). |
| Rename-intent abandon | 60 s (`rename.intent.abandon.millis`) | An unclaimed preparation may be CAS-aborted after this age (source stays live). Claimed transfers wait for a durable commit or fenced abort decision, regardless of age. |
| Client router cache TTL | 5 s | How long the client caches a Box→owner mapping before re-resolving. |
| Box ACL cache TTL (gateway, node) | 5 s | Keeps per-request authorization off ZooKeeper. Nodes answer `GetBoxAcl` uncached. A gateway invalidates its own entry on S3 CreateBucket, DeleteBucket and PutBucketAcl, and `TtlCache` never publishes a load that an invalidation raced. So later requests through the gateway that made a change see it, except that a ZooKeeper read lagging the write can itself be cached for up to the TTL. Other gateway replicas, and node-side authorization of native clients on a node that did not make the change, may apply the previous ACL (including a deleted Box's previous owner) for up to the TTL. Bucket existence is checked directly, not through this cache. |
| Continuation token | `lastKey` | `lastKey` alone resumes a range/reverse scan, exclusive in the scan direction. |
| LWW tiebreaker | `nodeId` (locked) | Deterministic, coordination-free. |
| TCP opcodes | incl. dedicated `RESPONSE_BUSY` and `RESPONSE_MOVED`, plus the cross-partition zero-copy ops `GET_CANDY_LOCATOR` / `PREPARE_RENAME` / `ZERO_COPY_PUT` / `COMPLETE_RENAME` and response `RESPONSE_CANDY_LOCATOR`, and the streamed-upload ops `STREAM_BEGIN` / `STREAM_APPEND` / `STREAM_COMMIT` / `STREAM_ABORT` with response `RESPONSE_STREAM_BEGIN` (new opcodes; an older node drops the connection, so upgrade nodes before gateways) | Backpressure, re-routing, and the cross-partition locator relay are first-class signals. |

## 12. Current design limits

- **Fixed hash partitions.** A Box keeps its creation-time partition count. Each ordered listing
  page queries all partitions. Automatic takeover requires the balancer. The affected partition
  is temporarily unavailable during fencing, replay, and publication.
- **Owner-local reads and compaction.** The partition owner serves reads and produces and commits
  compactions. Coordination callers poll for ownership and membership changes.
- **Buffered native TCP, except streamed uploads.** Native PUT, GET, and UploadPart carry data in
  one frame (16 MiB of data by default); `CandyboxClient.putCandyStream` / `uploadPartStream` send
  larger bodies as a streamed upload (§6). A native GET that exceeds the frame limit requires range
  reads. The S3 gateway
  streams large HTTP GET responses using native range reads sized to fit one frame and capped at
  8 MiB per slice. It checks each slice against the initial HEAD's object length and CRC32C and
  closes the connection if a later
  slice detects changed content after streaming has started. An S3 PutObject or UploadPart body
  larger than one frame (up to `s3.max-object-bytes`) is not aggregated: `S3UploadStreamer` hands
  it to the handler as a stream that buffers at most about 1 MiB per connection (reading from the
  socket pauses above that), and the handler forwards it as a streamed upload while it verifies
  the framing, signatures, `x-amz-content-sha256`, `Content-MD5` and checksums. The commit is sent
  only after the whole body passed, so a failed check publishes nothing. `100 Continue` is sent
  only when the body is first read (after authentication, authorization and the node's stream
  begin); a request refused earlier gets its final response and the connection closes, and a
  refused body already on its way is drained for at most 4 MiB before the connection closes. Gateway memory per such
  upload is the socket buffer plus one 4 MiB append; latency is one synchronous node round trip
  (with its BookKeeper writes) per 4 MiB. A streamed upload reads its body at the client's pace,
  so it runs on a thread of its own (`S3StreamedUploads`, created on demand and retired after a
  minute idle), not on the `s3.worker-threads` pool where it would stall every connection pinned
  to the same worker thread (#276). At most `s3.streamed-uploads.max` (64) run at once per
  gateway; one more is answered `503 SlowDown` before its body is read (bounded drain as above),
  rather than queued. Requests pipelined behind an upload wait for its response, and the socket
  is not read once its body has arrived until that response is out. The cap bounds threads,
  memory (about 5 MiB each) and node streams per gateway; a body that sends nothing for
  `s3.streamed-uploads.idle-timeout-ms` (120 s) fails with `400 RequestTimeout`. There is no
  minimum-throughput or total-duration limit: a client trickling bytes holds one upload slot (not
  a worker thread) until it finishes or goes idle. A node connection lost mid-stream (an I/O
  failure or timeout: an owner restart, or a node without the streaming opcodes) is
  `503 ServiceUnavailable`; deterministic protocol errors (an oversized frame, a codec error)
  stay `500`. Nothing is published unless the commit itself was applied: a connection lost during
  the commit leaves that unknown, so a retry with `If-None-Match: *` may get `412` for the object
  this request created. A body the HTTP decoder cannot parse (a malformed chunk) is
  `400 InvalidRequest`, publishes nothing and closes the connection. On shutdown the gateway stops
  accepting connections and gives running streamed uploads up to 10 s to finish before
  interrupting them. A signed upload of this size must send
  `x-amz-content-sha256`, and a checksum trailer must be declared in `x-amz-trailer`.
- **Same-Box copies.** CopyObject and UploadPartCopy are intra-Box operations. Copy and rename
  share Syrup segments (§6). UploadPartCopy buffers the source slice and writes a fresh part.
  The S3 gateway decodes `x-amz-copy-source` once (bucket/key split on the raw value) and
  treats a source `versionId=null` as the live object (objects are unversioned); any other
  source `versionId` is rejected as not implemented. `x-amz-metadata-directive: REPLACE` takes
  the request's `Content-Type` and `x-amz-meta-*` and may target the source itself; a self-copy
  without it is `400 InvalidRequest`, as on S3. Other standard object headers are not stored.
- **No server-side encryption.** Syrup data is stored as written. The S3 gateway rejects
  requests that ask for SSE before storing anything: SSE-S3 / SSE-KMS headers on PutObject,
  CopyObject and CreateMultipartUpload return `501 NotImplemented` (an unknown algorithm, or KMS
  parameters without `aws:kms`, is `400 InvalidArgument`), and SSE-C headers on object reads and writes return
  `400 InvalidArgument`.
- **Box deletion.** The deleting node takes over partitions whose leases are free. Partitions
  held by other live nodes fail a non-force delete. A force delete removes the descriptor and
  lets each owner's balancer sweep drop its partitions. With enumeration enabled, retired tagged
  allocations of deleted incarnations can be reclaimed (§9a). Legacy untagged ledgers remain
  outside the backstop. Legacy Box-deletion journaling is tracked in #60.
- **Syrup layout.** Object bytes always live in Syrups, including small objects. GC reclaims whole
  Syrups after the last reference is released and the GC grace period passes (§9). Repacking
  partially live Syrups is outside the baseline.

## 13. Compatibility and failure testing

The S3 gateway covers bucket and object operations, prefix/delimiter listings, single-range GET,
conditional GET/HEAD (`If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`,
evaluated before `Range` against the returned ETag and Last-Modified), multipart uploads,
same-bucket copies, and object tagging (Get/Put/DeleteObjectTagging, `x-amz-tagging` on PUT,
CreateMultipartUpload and copy). A request carrying an S3 subresource query parameter
that the gateway does not implement (for example bucket `?tagging` or `?policy`) is rejected with
`501 NotImplemented`; it never falls through to the plain object or bucket operation. With
authentication enabled it verifies SigV4 header and presigned requests and enforces bucket and
object ACLs. Optionally (`s3.sts.enabled`) it serves STS `AssumeRole` and `GetSessionToken` on
`POST /` and accepts the resulting temporary credentials (`x-amz-security-token`, header or
presigned). The session token is self-contained: the session's secret, principal, parent access
key and expiry sealed with AES-256-GCM under a cluster key shared by all gateway replicas through
the credentials file, so no session state is stored. A session carries exactly its parent key's
principal, cannot call STS itself, ends at its expiry, and is revoked when its parent key is
removed, re-mapped or given a new secret (the token seals a keyed fingerprint of the parent
secret), or when its sealing key is removed; session policies, role mappings and
web-identity federation are not implemented. The credential-scope region (S3 and STS scopes)
must equal `s3.region` unless `s3.auth.any-region` is set; either way the signing key is derived
from the scope's own region. It rejects uploads whose `Content-MD5` or `x-amz-checksum-*` value does not match
the received body, before storing anything. Only per-part CRC32C is kept with an object, so
request checksums are not returned on later reads. Native TCP supports SASL PLAIN over
TLS and SCRAM-SHA-256. The admin API supports HTTPS and bearer-token protection for its JSON
routes. See the [S3 compatibility harness](compat/s3-tests/README.md#supported-scope) for the
tested S3 subset and [operations guide](OPERATIONS.md#security) for security configuration.

Unit tests use in-memory fakes, and integration tests exercise real embedded BookKeeper and
ZooKeeper. The [disposable failure harness](compat/chaos/README.md) also runs initial multi-bookie
and owner fault schedules in separate containers and checks the integrity of acknowledged writes.
Its README records the measured evidence and the outstanding failure-test scenarios.

## 14. Managed namespace lifecycle

The native client supports managed Boxes for colocated namespace lifecycle records and items.
Each namespace's operations route by its lifecycle key. Item PUT and renewal commit together
in one WAL batch, and conditional retirement checks the lifecycle version and owner-admission
time under the same write lock. The retired lifecycle record persists as an identity barrier.
Managed Boxes use descriptor v3 and admit namespace operations and explicit Box administration.
See [the namespace lifecycle contract](docs/design/namespace-lifecycle.md) for
owner-admission timestamps, atomic renewal/retirement, native examples, resource
overhead, bounded cleanup, error/retry semantics and upgrade/rollback limits.
