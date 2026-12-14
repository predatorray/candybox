# Candybox — Operations Guide

How to run, tune, and reason about a Candybox cluster, plus its failure modes and current limitations.
For architecture and on-ledger formats see [`DESIGN.md`](DESIGN.md); for build/test see [`README.md`](README.md).

## Topology

A Candybox cluster is a set of **storage nodes** over a shared **Apache BookKeeper** ensemble and a
shared **ZooKeeper** ensemble:

- **BookKeeper** stores all ledgers — WALs, SSTables, Syrups (Candy bytes), and the per-partition
  manifests.
- **ZooKeeper** (via the coordination SPI) holds cluster membership, each Box's **descriptor**
  (its creation-time-fixed partition count), per-partition ownership **leases**, the versioned
  pointer to each partition's current manifest ledger, and the balancer's election lease +
  assignment table.
- Each **Box** is split into hash **partitions** (`partitions.per.box.default`, default 8); each
  partition is owned by exactly one node at a time (a fenced, movable lease) and is a full LSM
  engine. The owner is the sole writer of that partition's WAL, memtable flushes, and manifest.
  Clients route each request to the owner of the key's partition, so one Box's writes spread across
  the cluster. The **balancer** (`balancer.interval.millis` > 0; one node coordinates under the
  `cluster/balancer` lease) keeps partition ownership evenly distributed, both in total per node
  and per Box (no node holds more than ⌈partitions/nodes⌉ of one Box), fails over dead nodes'
  partitions, and rate-limits migrations away from live owners
  (`balancer.max.moves.per.round`). A new Box starts with every partition on the node that
  created it, and the balancer spreads it over the live nodes in the next rounds (8 partitions on
  3 nodes end up 3/3/2 within a few rounds at the default move limit); a partition does not answer
  while it moves.

A node is `CandyboxNode(nodeId, config, ledgerStore, coordination, clock, advertisedAddress)` wired
behind a `TcpTransportServer`; the advertised `host:port` is published to membership so the
cluster-aware `CandyboxClient(transport, coordination, config)` can route to and re-route between owners.

## Configuration reference (`CandyboxConfig`)

All knobs are configurable; pick defaults unless a workload demands otherwise.

| Knob | Default | What it controls |
|---|---|---|
| `sizeLimits.chunkSizeBytes` | 1 MiB | Syrup entry payload size. Must stay below BookKeeper's max frame size. |
| `sizeLimits.maxCandyKeyBytes` | 1 KiB | Max CandyKey length (UTF-8). |
| `sizeLimits.maxUserMetadataBytes` | 8 KiB | Max total user metadata per Candy. |
| `sizeLimits.maxLocatorBytes` | 256 KiB | Hard cap on a serialized CandyLocator. |
| `sizeLimits.maxCandySizeBytes` | 0 (unbounded) | Max Candy size; `0` = no limit. |
| quorum `WAL` / `MANIFEST` | 3/3/2 (E/Qw/Qa) | Recovery sources: all-replica write, majority ack. |
| quorum `SSTABLE` / `SYRUP` | 3/2/2 | Durable but read/throughput-optimized; replaceable via re-compaction. |
| `bloomBitsPerKey` | 10 | SSTable bloom filter sizing (~1% FPR). |
| `memtableFlushThresholdBytes` | 4 MiB | Memtable size that triggers a flush to an L0 SSTable. |
| `syrupRolloverBytes` | 1 GiB | Open Syrup size before rolling to a fresh one. |
| `syrupDedicatedThresholdBytes` (`syrup.dedicated.threshold.bytes`) | 4 MiB | A buffered (single-frame) PUT or part body larger than this is written outside the partition write lock: its BookKeeper appends, CRC32C and MD5 no longer block the partition's other requests, and the lock is held only for the commit. Such writes go to *lane* Syrups that each write holds exclusively and that are then reused (at most 4 idle lanes per partition, each rolled at `syrupRolloverBytes`), so the ledger count still grows with bytes written, not with object count: per partition, expect one open shared Syrup, up to 4 idle lanes, and one lane per large write in flight. Smaller bodies keep sharing the open Syrup under the lock. `0` (or negative) disables the dedicated path. Env `CANDYBOX_SYRUP_DEDICATED_THRESHOLD_BYTES`. |
| `maxFrameSizeBytes` | 16 MiB + 64 KiB | Protocol frame cap; oversized/malformed frames are rejected pre-allocation. 64 KiB is reserved for metadata, so the largest single-frame PUT / part / GET carries 16 MiB of data. Larger S3 PUT and part bodies are streamed across frames. |
| `ownershipLeaseTtlMillis` | 10 s | Partition ownership lease TTL; must be renewed within it. |
| `leaseRenewIntervalMillis` | 3 s | Lease heartbeat interval; `0` disables the background heartbeat. |
| `routerCacheTtlMillis` | 5 s | Client partition→owner routing-cache TTL. |
| `routerUnownedRetryMillis` | 15 s | How long the client retries (with backoff) a partition that has no owner during a handover before failing with a retriable `NotOwnerException` (S3: `503 ServiceUnavailable`). Keep it ≥ `ownershipLeaseTtlMillis` + `balancerIntervalMillis` to ride out a crash failover. |
| `partitionsPerBoxDefault` | 8 | Hash-partition count for a new Box when the creator passes none; fixed for the Box's lifetime. |
| `balancerIntervalMillis` | 0 (disabled) | Partition-balancing round period; **set > 0 in production** (shipped conf: 5 s). |
| `balancerMaxMovesPerRound` | 4 | Max partitions migrated away from live owners per round (failover is unlimited). Spreading a new Box counts against it: p − ⌈p/n⌉ moves for a Box of p partitions on n nodes (5 for 8 on 3). |
| `compactionIntervalMillis` (`compaction.interval.millis`) | 15 s (server; `0` in the bare `CandyboxConfig` builder) | Background maintenance tick: compaction, ledger GC, rename-intent finalize and the multipart/locator-relay sweeps. `0` disables it. |
| `l0CompactionTrigger` | 4 | L0 SSTable count that triggers a compaction. |
| `l0StallThreshold` | 12 | L0 SSTable count at which writes are rejected with `BUSY`. |
| `compactionTargetFileSizeBytes` (`compaction.target.file.size.bytes`) | 8 MiB | Data size at which compaction starts a new output SSTable. Compaction also starts a new table early when its bloom filter or index would pass 1 MiB, so that every block fits in one BookKeeper entry (5 MiB by default). |
| `maxClockSkewMillis` | 5 min | HLC skew-rejection bound on observed timestamps. |
| `tombstoneGcGraceMillis` | 24 h | Late-write window before a bottommost tombstone may be dropped. |
| `ledgerGcGraceMillis` | 5 min | Grace before an obsoleted ledger (compaction input, dead Syrup, rotated WAL, prior owner's manifest) is deleted; also gates Box-global GC of cross-partition-shared Syrups. |
| `zero.copy.relay.budget.bytes` | 32 MiB | Bytes of cross-partition zero-copy locator relays one node may retain in ZooKeeper, including claimed transfers; past it, cross-partition copy/rename answers BUSY. Env `CANDYBOX_ZERO_COPY_RELAY_BUDGET_BYTES`. |
| `rename.intent.abandon.millis` | 60 s | Cross-partition rename: unclaimed preparations can be CAS-aborted after this age (source stays live); pending, unclaimed zero-copy locator relays are reaped after the same age (by maintenance, or inline once a partition reaches its cap of 1024 retained relays). Claimed transfers never expire. A relay embeds the source locator and a committed transfer also stores its result, so allow space below ZooKeeper's `jute.maxbuffer` (1 MiB by default). Env `CANDYBOX_RENAME_INTENT_ABANDON_MILLIS`. |

Leveled compaction also takes a per-level byte budget (`levelBaseBytes` 10 MiB, `levelMultiplier` 10):
level N's budget is `levelBaseBytes × multiplier^(N-1)`.

> **Important:** the server runs background maintenance every 15 s by default. Setting
> `compaction.interval.millis=0` disables it, so L0 grows until writes hit `BUSY` and nothing reclaims
> obsolete ledgers. A failing step is logged at ERROR as `Background <step> failed on node <id>` and does not stop the others. The bare
> `CandyboxConfig` builder still defaults to `0` so tests are deterministic; the steps can also be run
> manually via `CandyboxNode.compactOwnedBoxesOnce()` / `collectGarbageOnce()`.

Cross-partition transfers claim a durable relay before the destination WAL append. Claimed relays
keep their bytes pinned regardless of elapsed time. If a request fails before its committed result
is recorded, retry the operation with a fresh relay; its original claim remains protected until
destination handover. Releasing/reopening that partition fences and recovers its old WAL; the next
GC maintenance pass publishes recovered refs before reclaiming old claims. A committed relay whose
refs/rename marker publication failed can instead finish via the same relay without another write.
Renames also commit a destination receipt atomically with the PUT. Maintenance republishes missing
markers after recovery, including when the relay's committed-result write failed. Source timeout
never discards an intent whose relay is claimed. A newer destination owner fences/replays its old
WAL before deciding commit (receipt present) or abort (receipt absent). After the source's durable
HLC-conditioned delete is acknowledged, maintenance clears the receipt, relay/pin, then marker;
interrupted cleanup retries. While a participant or coordination remains unavailable, unresolved
intents and pins remain protected rather than guessing a timeout outcome.
Do not delete claimed relay keys manually: a paused consumer may still append. A force-deleted Box
with live remote owners retains claimed relays until their destination engines close or the
allocation registry fences/retires the matching destination writer epochs. Recreated Box names do
not release an old incarnation's claims. Missing fencing evidence leaves a claim held.

Relay format v2 requires a stopped-cluster upgrade from earlier releases. Stop every older server
before starting upgraded servers; mixed-version rolling operation cannot enforce claim retention.
Pending v1 relays remain readable after the upgrade.

## Consistency & backpressure

- **Per-key linearizable on the owner.** Every key maps to one partition, and a single fenced owner
  serializes all writes for a partition and stamps a Hybrid Logical Clock at ingest; reads resolve
  to the highest HLC (LWW, nodeId tiebreaker). The only per-key eventual-consistency window is
  ownership handover. Cross-partition operations are weaker: listings are scatter-gather merges,
  `deleteRange` is one tombstone per partition (idempotent, not atomic), and a cross-partition
  rename is copy-then-delete across two owners — only **eventually atomic**, converging to "source
  gone, destination present" via a durable rename intent, atomic destination receipt, and
  coordination marker. Convergence requires recovery and successful maintenance/coordination;
  a newer source version survives. Readers may temporarily see both keys. A
  same-partition rename is fully atomic.
- **Backpressure.** When a Box accumulates `l0StallThreshold` L0 SSTables, writes return a retriable
  `BUSY` (protocol `RESPONSE_BUSY`) instead of blocking. Clients should back off and retry; the stall
  clears once compaction drains L0.
- **Connection backpressure.** Below that, the listener stops reading from a connection that has
  `server.max.inflight.per.connection` requests already queued for the handler, or whose peer is not
  draining the responses already written. Work and buffered output are therefore bounded per
  connection, and a slow reader throttles itself rather than the node's heap. A node shutting down
  stops accepting first and gives in-flight requests `server.drain.timeout.millis` to finish.

## Failure modes & recovery

| Situation | Behaviour |
|---|---|
| **Bookie loss, quorum still met** | Writes/reads continue (entries reach ack-quorum on surviving bookies). |
| **Bookie loss, ensemble can't form** | A new-ledger write fails cleanly with a `StorageException` (no hang); it succeeds again once enough bookies return. |
| **Open Syrup sealed under the writer** | The engine abandons the dead Syrup and rolls to a fresh one on the next write; already-written Candies stay readable. |
| **Owner crash / lease loss** | Another node acquires the lease, **recover-opens (fences)** the prior WAL and manifest, replays them, advances its HLC past the max observed, opens fresh WAL/manifest ledgers, flushes the replayed WAL to an SSTable, and CAS-advances the ZK manifest pointer. The old owner is fenced: its writes fail with `FencedException`. Taking over a partition with unflushed writes therefore needs an SSTable ledger to be creatable; until it is, recovery fails and is retried, and the prior WAL stays intact. The node heartbeat registers the lease before recovery starts and renews it independently of replay I/O. Renewal failure or node shutdown permanently cancels that acquisition. Publication atomically checks the ownership epoch together with the manifest-pointer version, so a superseded recoverer cannot publish or serve. Failed or ambiguous publication closes local handles but leaves allocated ledgers for reconciliation. |
| **Zombie owner / zombie compactor** | A fencing token on every manifest append, plus BookKeeper recover-open, reject any commit from a superseded owner. |
| **Client hits the wrong node** | The node replies `RESPONSE_MOVED(ownerNodeId)`; the client re-resolves via coordination and retries. |
| **Partition momentarily unowned** (handover gap: after the old owner releases or its lease lapses, before the new owner acquires) | The node replies `RESPONSE_UNAVAILABLE`, never `NOT_FOUND`, which is reserved for a missing Box or key. The client treats that, a missing lease holder, and a crashed holder (no longer a member, or refusing connections, while its lease runs out) as a gap: it re-resolves with exponential backoff for up to `routerUnownedRetryMillis`, then fails with `NotOwnerException` (S3 gateway: `503 ServiceUnavailable` + `Retry-After`). A request already in flight when its node dies is not replayed (it may have applied); it fails at once with a retriable `NotOwnerException`. Connection setup and RPC deadlines also bound unreachable owners (see Client timeouts below). The wait is per partition and holds the calling thread (an S3 gateway worker), but partitions orphaned together are usually re-owned in the same balancer round, so a fan-out listing rarely waits much longer than one gap. `RESPONSE_UNAVAILABLE` is new in 0.2: upgrade clients and gateways before nodes, since older clients cannot decode it. |
| **Clock skew** | HLC ordering survives a regressing wall clock; an observed HLC leading local time by more than `maxClockSkewMillis` is rejected. The manifest keeps the highest HLC ever flushed, so once an owner with a far-ahead clock has flushed, every later takeover fails until real time catches up; fix that clock, or temporarily raise `maxClockSkewMillis` on the recovering node. |
| **Crash mid cross-partition rename** | Converges by roll-forward: the source owner finalizes its durable rename intent against the destination's rendezvous marker — synchronously, on its background maintenance sweep, or after a handover replays the intent. The destination PUT and receipt share one WAL entry; recovery/maintenance republishes a missing marker. Marker present ⇒ conditionally delete the captured source version and acknowledge completion. Absence alone never proves abort: only an unclaimed relay CAS or a recovered/fenced destination with no receipt permits abandonment. Convergence requires recovery and successful maintenance/coordination; no client retry is needed. A rewritten source survives. |

With the balancer enabled (`balancerIntervalMillis > 0`), a dead node's partitions are reassigned
and taken over automatically within a round or two once both its leases and its ZooKeeper session
(15 s requested; the server may negotiate it within its own bounds) have expired. A node that only
loses its session keeps the partitions it still holds valid leases on. A node's `members/<nodeId>`
znode is ephemeral; one left persistent by an older version is converted when that node next starts,
and must be deleted by hand if the node never comes back. With it disabled, recovery requires some
node to take over unowned partitions manually (`CandyboxNode.openPartition` / `openBox`).

Delimiter listings (S3 `CommonPrefixes`) are rolled up by the nodes as of 0.2. Old and new peers
still interoperate: a 0.2 gateway rolls up whatever a 0.1 node returns un-rolled, so until the nodes
are upgraded, delimiter listings behave as in 0.1 (a prefix can repeat across pages).

MD5-based S3 ETags write `CandyLocator` format v4 (WAL, SSTables, rename receipts and locator
relays) and manifest format v8 (multipart part MD5s). Upgraded readers still accept locator v3 and
manifest v2–v7, so existing objects stay readable and keep their CRC32C-form ETags. Older binaries
cannot read v4 locators or v8 manifests, so this upgrade follows the same coordinated, stopped-cluster
procedure below, and rolling back after upgraded nodes have written requires the pre-upgrade backup.
Within that procedure, start the upgraded nodes before the upgraded S3 gateways: an upgraded
gateway sends MD5 entity tags (tag kind 1) in conditional requests, which older nodes reject. The new protocol
fields are trailing and optional, so an older gateway keeps working against upgraded nodes (it
renders the CRC32C form), and a newer gateway against an older node falls back to the CRC32C form
everywhere except the PUT response, which is the MD5 of the request body. While old and new gateways
serve the same objects behind one load balancer, the same new object reports its MD5 ETag through
new gateways and the CRC32C form through old ones, which breaks ETag comparisons (`If-Match`, sync
tools) until every gateway is upgraded; keep that window short.

Objects written before the upgrade keep their CRC32C-form ETag, so a client-side MD5 check (AWS
SDK v1 `getObject`, ETag-comparing sync tools) still fails for them. CopyObject, even onto the same
key with `x-amz-metadata-directive: REPLACE`, keeps that ETag because it does not reread the bytes;
rewrite such an object with a PUT (or a multipart upload) to give it an MD5 ETag.

Computing the MD5 costs CPU on the partition owner while it writes object bytes: roughly
600 MiB/s per core (measured with the JDK `MessageDigest` on a 16 MiB buffer), so about 27 ms for a
16 MiB PUT, on top of the BookKeeper appends. For a PUT or part body larger than
`syrup.dedicated.threshold.bytes` (4 MiB by default) and for every streamed upload, that work runs
outside the partition write lock, so it delays only the request itself; the lock is held just for
the commit (precondition check, HLC stamp, WAL append or manifest edit). Smaller bodies are still
hashed under the lock, which costs at most a few milliseconds each. The S3 gateway also hashes a
single PUT once for its ETag, reusing the `Content-MD5` check's digest when the client sent one.
There is no switch to disable MD5 ETags.

`PutLockHoldBenchmark` (in `candybox-lsm` tests; run it with `-Dcandybox.bench=true`, see its
Javadoc) measures how long a small PUT waits behind 16 MiB PUTs or parts on the same partition,
with the dedicated path on and off.

S3 CopyObject with `x-amz-metadata-directive: REPLACE` sends copy requests with body version 4,
which older nodes reject. Upgrade every node before the gateways (or native clients) that issue
such copies. Do not roll nodes back while those gateways run. If you do, REPLACE copies fail
with an error instead of succeeding, and plain copies keep working.

Standard S3 object headers (`Cache-Control`, `Content-Disposition`, `Content-Encoding`,
`Content-Language`, `Expires`; #244) are stored in a new non-critical field of `CandyLocator` v4,
so the locator version does not change and no stopped-cluster upgrade is needed for it: a node
that predates the field keeps it unchanged on every rewrite and serves the object without the
headers. Upgrade every node before the gateways. An upgraded gateway sends PUTs and
CreateMultipartUploads that carry headers, and every CopyObject with
`x-amz-metadata-directive: REPLACE`, with request body version 5, which older nodes reject with an
error instead of dropping or keeping the wrong headers; requests without headers are unchanged.
The headers total at most 8 KiB per object (fixed, enforced by the client and the node; the
gateway answers `400 MetadataTooLarge`). A multipart upload created with headers is recorded in
manifest format v9 (other edits stay v8). A node logs at INFO when it writes a v9 edit to a
manifest ledger or replays one with v9 edits. A binary that predates this change cannot recover a
partition whose current manifest ledger holds a v9 edit; it fails with "Unsupported ManifestEdit
version: 9" (no data is lost, and an upgraded node recovers the partition). To roll nodes back:

1. Roll the S3 gateways (and native clients that send headers) back first, so no new
   CreateMultipartUpload carries headers.
2. List in-flight uploads (`ListMultipartUploads`) and complete or abort those created with
   headers. Otherwise they linger until the multipart TTL (seven days by default).
3. Rolling-restart the upgraded nodes, so every partition is handed over between upgraded owners.
   A handover writes a fresh manifest whose checkpoint no longer holds those uploads, so it is v8
   again. Partitions that never logged a v9 edit can skip this step.
4. Roll the nodes back.

S3 object tags (#250: Get/Put/DeleteObjectTagging, `x-amz-tagging` on PutObject,
CreateMultipartUpload and CopyObject with `x-amz-tagging-directive`) are stored the same way, in
another non-critical `CandyLocator` v4 field, so they need no stopped-cluster upgrade either: an
older node keeps the tags unchanged on every rewrite and serves the object without them. Upgrade
every node before the gateways. An upgraded gateway sends PUTs (buffered or streamed) and
CreateMultipartUploads carrying tags, and CopyObjects with `x-amz-tagging-directive: REPLACE`, with request body version 6, and
Put/DeleteObjectTagging as a new request type; an older node rejects the former with an error and
drops the connection on the latter, so tags are never silently lost. Against an older node,
GetObjectTagging answers an empty tag set and GET/HEAD omit `x-amz-tagging-count`. Tag limits
are S3's and fixed: 10 tags per object, keys of 1–128 and values of up to 256 characters (the
gateway answers `400 InvalidTag`). A multipart upload created with tags is recorded in manifest
format v10, which binaries that predate tags cannot recover ("Unsupported ManifestEdit version:
10"); roll back with the steps above, completing or aborting uploads created with tags (or
headers) in step 2.

Manifest records use format v8 (v9 for edits adding a multipart upload with object headers, v10
with object tags); upgraded readers still accept v2–v10. Binaries older than the
receipt release cannot recover v7 or v8 records, and binaries older than MD5 ETags cannot recover v8
records; neither can roll back a partition after an upgraded writer has owned it. Follow the
coordinated upgrade below rather than assigning new-format partitions to older readers.

Same-partition rename immediately writes WAL kind 3 (atomic batch v1); cross-partition rename
writes kind 4 (PUT plus receipt v1), and manifests use version 7 for retained receipts. Older
builds cannot recover these new records. **Use a coordinated maintenance
upgrade for this change:** stop traffic and all nodes, back up the stopped cluster, install the
receipt/batch-capable binary on every node, then restart all nodes and resume traffic. Do not run mixed
old/new owners or downgrade binaries after new nodes start writing; restore the pre-upgrade backup
if rollback is necessary. Runtime reader capability checks and a separate writer activation gate
remain tracked by [#157](https://github.com/predatorray/candybox/issues/157); this release does not
provide a zero-downtime mixed-version rollout. WAL batches and PUT/receipt envelopes are capped at 1 MiB including framing;
BookKeeper frame limits must accommodate that payload plus its protocol overhead (the standard
5 MiB frame setting does).

## Garbage collection

Run by each partition's owner, against the committed manifest, after `ledgerGcGraceMillis`:

- **SSTables** removed by a committed compaction are deleted.
- **Syrups** no longer referenced by any SSTable, the memtable, an in-flight multipart upload, or the
  open write Syrup are
  whole-ledger-deleted (v1 reclaims a Syrup only once *every* segment in it is dead — no defragmentation,
  so deletes/overwrites cause Syrup space amplification until the whole ledger dies).
- **WAL** ledgers rotated out at flush are deleted once their mutations are durable in an SSTable.
- After a handover, the prior owner's **manifest** and **WAL** ledgers are deleted. The new owner
  flushes a non-empty WAL replay to an SSTable as part of recovery.

These ledgers are tracked as *pending deletes* in the manifest until the delete succeeds, so a failed
delete is retried on a later pass and a new owner finishes whatever its predecessor left behind.

**Box-global GC.** Because cross-partition zero-copy copy/rename lets a destination partition share a
source partition's Syrup segments, each partition owner publishes the Syrups it references to
coordination (`boxes/<box>/partitions/<p>/refs`). A partition's GC skips any Syrup a
sibling partition still references, so a shared Syrup is reclaimed only once **no** partition of the
Box references it (still gated by `ledgerGcGraceMillis`). A partition re-checks its own references
when it claims a Syrup for deletion, and a Syrup that is referenced again restarts its grace period
once orphaned anew, so renaming an object away and back no longer loses its bytes through a stale
orphan entry. A partition keeps publishing a Syrup it orphaned for one grace period, so the grace
period always counts from the last reference anywhere in the Box (#66). A locator resolved before
its Syrup was reclaimed and zero-copy-put afterwards is not yet guarded against (#65).

Ledgers no manifest ever recorded (written by a flush or compaction that then failed, by an owner
that crashed before flushing, or by a handover that failed or lost the manifest-pointer race) leak
until an enumeration backstop is added (#105).

## Observability

`BoxEngine.stats()` returns a `BoxEngineStats` snapshot: cumulative `puts`, `deletes`, `gets`, `heads`,
`lists`, `flushes`, `compactions`, and `stallRejections`. Logging is SLF4J with box / key / ledger
context. Each node also exposes a small Prometheus exposition on its HTTP health port
(`/metrics`, port 9710 by default), and the gateway's health port (9712 by default) does the same.

### Admin / dashboard API (`candybox-admin-api`)

A stateless HTTP service that fans out reads against the cluster and serves a React+MUI web
dashboard. Like the S3 gateway it's a *client* of the cluster — it never touches BookKeeper
directly. Single port (default `9713`); the SPA lives at `/ui/` and the JSON API at `/api/*`.

| Variable | Default | Purpose |
|---|---|---|
| `CANDYBOX_ADMIN_PORT` | `9713` | TCP port for the JSON API + UI. |
| `CANDYBOX_ADMIN_BIND` | `0.0.0.0` | Bind interface. |
| `CANDYBOX_ADMIN_CORS` | `*` | `Access-Control-Allow-Origin`. Tighten in production. |
| `CANDYBOX_ADMIN_UI` | (enabled) | Set to `false` to disable `/ui/*` and run headless. |
| `CANDYBOX_ADMIN_ZK` | (unset) | ZooKeeper connect string. Enables the live cluster/box reads; unset = empty-data demo mode. |
| `CANDYBOX_NODE_CONNECT_TIMEOUT_MS` | `5000` | Bound on connecting to a node (TCP connect, each TLS handshake read). `0` = no limit. |
| `CANDYBOX_NODE_READ_TIMEOUT_MS` | `120000` | Bound on each blocking read awaiting a node's response; a pooled connection to a lost host fails after this long. `0` = no limit. |
| `CANDYBOX_ADMIN_SCRAPE_TARGETS` | (empty) | Comma-separated Prometheus URLs (e.g. each node's `http://host:9710/metrics`). Drives the Metrics page. |
| `CANDYBOX_ADMIN_SCRAPE_INTERVAL_MS` | `5000` | Scrape interval. |
| `CANDYBOX_ADMIN_SCRAPE_WINDOW` | `60` | Samples retained per series (≈ 5 minutes at the default interval). |

Routes:

| Method · Path | Returns |
|---|---|
| `GET /api/cluster` | nodes, owned-box counts, ownerless boxes |
| `GET /api/boxes` | all box names + owner |
| `GET /api/boxes/{name}` | one box (owner, metadata) |
| `GET /api/boxes/{name}/objects?prefix=&startAfter=&max=` | candy listing |
| `GET /api/lsm` | per-box manifest version + fencing token (coordination-derived) |
| `GET /api/metrics` | passthrough of the latest scrape text |
| `GET /api/metrics/timeseries?names=a,b,...` | the rolling per-series window |
| `GET /healthz`, `GET /readyz` | same paths as the node probes; `/readyz` is 503 while this process's ZooKeeper session is disconnected |
| `GET /ui/*`, `GET /` | static SPA bundle (or a placeholder if `-Pfrontend` was off) |

v1 has **no authentication** (matching the rest of candybox today); the deploy assumption is a
trusted network. The single mutating dashboard operation in v1 — deleting an object — goes through
the S3 gateway from the browser, not through this API. See `WEB_DASHBOARD_PLAN.md`.

## Security

Candybox secures every channel with SASL authentication, per-Box/per-object ACLs, and in-process
TLS. The full design lives in [`AUTH_PLAN.md`](AUTH_PLAN.md); this section is the operator view.
All keys below follow the usual convention: any key can come from the environment as
`CANDYBOX_<KEY>` (dots to underscores, upper-cased).

### Client timeouts

The S3 gateway (`node.connect.timeout.ms`, default 5000, and `node.read.timeout.ms`, default 120000;
env `CANDYBOX_NODE_CONNECT_TIMEOUT_MS` / `CANDYBOX_NODE_READ_TIMEOUT_MS`) and the admin API (the same
env vars) retain their TCP connect and per-read timeouts. Each borrowed connection completes its
own TLS/SASL setup. The cluster client additionally uses these positive limits:

| Property (gateway) / CandyboxConfig builder | Default | Environment (gateway and admin) |
| --- | --- | --- |
| `client.connections.per.node` / `clientConnectionsPerNode` | 4 | `CANDYBOX_CLIENT_CONNECTIONS_PER_NODE` |
| `client.max.concurrent.requests` / `clientMaxConcurrentRequests` | 64 | `CANDYBOX_CLIENT_MAX_CONCURRENT_REQUESTS` |
| `client.acquire.timeout.millis` / `clientAcquireTimeoutMillis` | 5000 | `CANDYBOX_CLIENT_ACQUIRE_TIMEOUT_MILLIS` |
| `client.request.timeout.millis` / `clientRequestTimeoutMillis` | 120000 | `CANDYBOX_CLIENT_REQUEST_TIMEOUT_MILLIS` |

One exclusive connection serves each RPC; idle connections are reused. Acquisition waits for a
slot for at most its budget, without cancelling the caller holding that slot. The overall monotonic
RPC deadline includes routing, coordination, backoff, acquisition, TLS/SASL setup, writing and reading
(including trickling responses). It applies per routed RPC, so a sequential multi-partition operation
can consume multiple RPC budgets. The single-node Java client and CLI use the same default limits.
Admission counts active and waiting RPC actions with a bounded executor handoff queue: excess RPCs fail immediately
with `BusyException` (gateway HTTP 503). This bounds node calls occupying gateway workers; the gateway's
existing worker/HTTP admission limits still apply independently.

Expiry or caller interruption cancels that RPC and closes only its borrowed connection. A failed
connection is discarded individually; healthy peers remain reusable. Shutdown stops admission,
cancels waiters and closes idle and borrowed connections immediately; it does not drain mutations.
An uninterruptible DNS lookup or transport setup may finish later; its resulting connection is
closed before dispatch. Such work continues to count against the bounded worker capacity until it
returns. Transport implementations must make connection close unblock active I/O, as TCP does.

Failures after dispatch have an **unknown mutation outcome** and are surfaced without automatic
replay, including requests to any member. Only failed connection setup, explicit MOVED and explicit
UNAVAILABLE responses permit routing retries. Inspect object state before retrying an ambiguous write.
No wire format or persisted data changes are involved; old nodes work with new clients, and client
rollback needs no migration. Listings remain sequential and fail the whole page on a partition error.

### Clients / S3 gateway / admin API → storage nodes (SASL + TLS)

On each node:

```properties
auth.enabled=true                  # SASL on the TCP listener
auth.required=true                 # false = unauthenticated connections pass as anonymous
auth.sasl.mechanisms=PLAIN,SCRAM-SHA-256
auth.credentials.file=/etc/candybox/credentials.properties
auth.super.users=Gateway:s3-gw,Admin:admin-api

tls.enabled=true                   # PEM paths; the key must be UNENCRYPTED PKCS#8
tls.cert.path=/etc/candybox/tls/tls.crt
tls.key.path=/etc/candybox/tls/tls.key
tls.ca.path=/etc/candybox/tls/ca.crt
tls.client.auth=false              # true = demand a client certificate (mTLS)
```

Generate credential-file entries with `candybox make-credentials <user>`; the file is reloaded on
change (rotation needs no restart), and `plain:` verifiers are accepted for dev fixtures. Choose
**PLAIN only on TLS listeners** (the password crosses the wire; the server stores a one-way hash);
**SCRAM-SHA-256** never sends the password and mutually authenticates, so it is the safer choice
when TLS terminates elsewhere. Dev certificates: `examples/security/gen-dev-certs.sh`.

Anything dialing the nodes uses the client side of the same surface (gateway, admin API, CLI):

```properties
auth.client.mechanism=PLAIN
auth.client.username=s3-gw
auth.client.password.file=/etc/candybox/s3-gw.password
tls.enabled=true
tls.ca.path=/etc/candybox/tls/ca.crt
```

The CLI takes the same via `--user/--password-file/--mechanism/--tls/--tls-ca` or
`CANDYBOX_AUTH_*`/`CANDYBOX_TLS*` env vars.

### S3 clients → gateway (SigV4 region)

With `s3.auth.enabled=true` the gateway verifies AWS Signature Version 4, and by default (like AWS)
it rejects a request whose credential scope names a region other than `s3.region` (default
`us-east-1`) with `400 AuthorizationHeaderMalformed`. S3-compatible servers such as MinIO,
SeaweedFS and RustFS accept any region, and some clients and test fixtures rely on that, sometimes
signing with several regions against one endpoint. For those deployments set
`s3.auth.any-region=true` (env `CANDYBOX_S3_AUTH_ANY_REGION=true`; default `false`):

```properties
s3.auth.enabled=true
s3.auth.any-region=true   # accept SigV4 scopes for any region; s3.region stays the ?location answer
```

The option only removes the region equality check, and it applies to every SigV4 scope the
gateway verifies: S3 requests, requests made with STS temporary credentials
(`x-amz-security-token`), and the STS endpoint itself (see S3 temporary credentials below).
Header-signed, presigned and `aws-chunked` signed-streaming requests (including uploads streamed
beyond one frame) are still verified with a signing key derived from the region in the request's own
credential scope, so a signature made for a different region or with a wrong secret still fails with
`403 SignatureDoesNotMatch`, and the scope's service must still match the endpoint (`s3`, or `sts` on
the STS endpoint). `GetBucketLocation` keeps returning `s3.region`. Keep the strict default
for AWS-faithful deployments; the option is meant for development, testing and S3-compatible setups.
An empty scope region is always rejected with `400 AuthorizationHeaderMalformed`.

Set the flag identically on every gateway behind one endpoint: during a rolling change, or with mixed
values, a client signing for another region gets `400 AuthorizationHeaderMalformed` only from the
strict instances. Gateways are stateless and the flag persists nothing, so rolling back is just
unsetting it (or setting `false`) and restarting each gateway, which restores the strict AWS
behavior with no data impact. With `s3.auth.enabled=false` the flag has no effect (logged at INFO).

**Credential-scope date.** Whatever `s3.auth.any-region` is set to, the date in the credential
scope (`yyyyMMdd`) must equal the date of the request timestamp, as on AWS. The timestamp is
`x-amz-date` (or, when that header is absent, `Date`) on header-signed requests and `X-Amz-Date` on
presigned URLs, and must be ISO-8601 basic UTC (`yyyyMMdd'T'HHmmss'Z'`): an RFC 1123 `Date` or an
out-of-range value such as `T240000Z` is rejected with `400 InvalidRequest`. A mismatched scope date
is rejected before the signature is checked: header-signed requests (and so signed-streaming
uploads) get `400 AuthorizationHeaderMalformed`, presigned URLs get
`400 AuthorizationQueryParametersError`, both with "Invalid credential date. Date is not the same as
X-Amz-Date.", and the STS endpoint answers `SignatureDoesNotMatch` (with HTTP 400, like its
scope-region error). Session-token requests are checked the same way. Correct SigV4 signers always
sign with the request's own date, so only a client clock or signing bug triggers it.

### Authorization (ACLs)

Data and ACL requests are authorized against the caller's principal (`User:alice`, `Gateway:s3-gw`, ...).
A Box's ACL document (owner + additive grants, stored in ZooKeeper) governs READ / WRITE /
READ_ACP / WRITE_ACP / ADMIN; the creator owns the Box, and `ListBoxes` only reveals READable
Boxes. Objects additionally carry their own owner + grants inside the `CandyLocator` (the S3
union rule: an object grant can open READ on a single object inside a private Box). Copy, rename and
upload-part-copy need WRITE on the Box plus READ on the source object.

`BoxInfo` is routing metadata: after any configured SASL authentication, callers can discover a
named Box's existence and partition count without Box READ. Fresh clients need this lookup before
the owning node can evaluate object-only grants. It grants no data or ACL access; `HeadBox`,
listings, and the actual keyed requests retain their permission checks. Manage ACLs with:

```
candybox acl get|set|grant|revoke <box> [--object <key>]
e.g. candybox acl grant photos AllUsers:READ          # public-read Box
```

`auth.super.users` principals bypass ACLs entirely — list the S3 gateway and admin API service
accounts there. A Box created before authorization (no document) falls back to
authenticated-full-access.

Box ACL documents are cached for 5 s, both by each S3 gateway and by each node for its own
authorization checks. A node answers an explicit `GetBoxAcl` (the gateway's lookup) with a fresh
ZooKeeper read. A gateway drops its cached entry when it creates or deletes a bucket or changes
its ACL through S3. An ACL lookup that was already in flight during such a change is answered but
not cached. So after its own bucket lifecycle and ACL changes, a single gateway authorizes later
requests against the current ACL, whichever node handled the change. One exception remains: if
the node's read reaches a ZooKeeper server that has not yet applied the write, the gateway can
cache that lagging ACL for up to 5 s. Requests that were already being authorized when
the change was made may still complete under the previous ACL.

These bucket-level S3 routes check that the bucket exists against the cluster rather than the
cache, so a deleted bucket reports `NoSuchBucket` right away:

- HEAD, `?location`, `?versioning`, `?acl` (GET and PUT) and multi-object delete (`POST ?delete`)
  check it explicitly.
- Listings, `?versions` and `?uploads` get it from the store call.

Two windows remain, each bounded by the 5 s TTL:

- **Other gateway replicas.** Gateways are stateless and do not share their caches. After a
  bucket is deleted, re-created or re-ACLed through one replica, or through the CLI, another
  replica can authorize against the previous ACL for up to 5 s.
- **Native clients.** Requests from the CLI or the Java client are authorized by the node that
  receives them, against that node's cache. After a change made through another node, that node
  can apply the previous ACL for up to 5 s. This includes the previous owner's access to a
  re-created bucket of the same name.

Changing grants and deleting then re-creating a bucket are both subject to these windows; neither
avoids them. Deleting and re-creating has one extra effect: the previous owner's access can
briefly extend to the new bucket of the same name.

### S3 temporary credentials (STS)

With SigV4 enabled (`s3.auth.enabled=true`, access keys as `s3.key.<id>.secret` /
`s3.key.<id>.principal` in `auth.credentials.file`), the gateway can also issue and accept
temporary credentials, the way MinIO serves STS on its S3 port:

```properties
# gateway properties
s3.sts.enabled=true                    # default false; requires s3.auth.enabled=true
s3.sts.max-duration-seconds=43200      # DurationSeconds cap, 900..129600 (default 12 h)

# credentials file (the same file on every gateway replica)
s3.sts.key.k1=<base64 of >= 32 random bytes, e.g. `openssl rand -base64 32`>
s3.sts.active-key=k1                   # set it explicitly; required once several keys exist
```

Env overrides follow the usual rule (`CANDYBOX_S3_STS_ENABLED`, `CANDYBOX_S3_STS_MAX_DURATION_SECONDS`).
The gateway refuses to start with `s3.sts.enabled=true` unless authentication is on and an active
key is configured. The `s3.sts.*` entries are validated separately from the rest of the file. An
invalid section is logged at WARN and counted in `candybox_s3_gateway_credential_load_errors_total`
on the gateway's `/metrics`. Examples are bad base64, a key shorter than 32 bytes, an undefined
`s3.sts.active-key`, or several keys with no active key. The gateway then keeps the session-token
keys it last loaded (none at startup), while SASL users and `s3.key.*` changes in the same file
still apply. A failed reload of the whole file increments the same counter.

- **Endpoint.** `POST /` with a form body, SigV4-signed with credential scope service `sts`
  (what the AWS SDK STS clients send) and the region `s3.region`, or any region with
  `s3.auth.any-region=true` (see above). `AssumeRole` and `GetSessionToken` are supported; they return
  `AccessKeyId` (`ASIA…`), `SecretAccessKey`, `SessionToken` and `Expiration`. `DurationSeconds`
  must be between 900 and `s3.sts.max-duration-seconds` (default 3600).
  `AssumeRoleWithWebIdentity`, `AssumeRoleWithSAML`, `GetCallerIdentity` and the other actions
  return `InvalidAction`.
- **Identity.** A session acts as exactly the principal of the long-term key that requested it.
  `RoleArn` and `RoleSessionName` are validated and echoed but grant nothing (there are no role
  mappings). Session policies (`Policy`, `PolicyArns`) and MFA parameters are rejected with
  `InvalidParameterValue` rather than ignored. Session credentials cannot call STS themselves, so a
  session cannot extend itself.
- **Use.** Clients send the token as `x-amz-security-token` (header-signed requests, including
  streamed uploads) or `X-Amz-Security-Token` (presigned URLs). A token sent as a header must be
  listed in `SignedHeaders`, which the AWS SDKs always do; otherwise the request is `403 AccessDenied`. A token that is malformed, altered,
  sealed under an unknown key, or paired with another access key is `400 InvalidToken`; an expired
  one is `400 ExpiredToken`.
- **No shared state.** The token is the credential itself, encrypted and authenticated with
  AES-256-GCM under the active key; any replica with the same credentials file verifies it, and
  nothing is stored in ZooKeeper or BookKeeper.
- **Revocation.** Sessions end at their expiration. The following revoke every session derived
  from a parent `s3.key.<id>` as soon as the credentials file reloads (about a second):
  - deleting the parent key;
  - changing its principal;
  - rotating its secret in place (same access key id, new `secret`). The token seals a keyed
    fingerprint of the parent secret, compared in constant time.

  Restoring the exact previous entry restores the parent's unexpired sessions. Removing an
  `s3.sts.key.<id>` revokes every session sealed under it. There is no per-session revocation list.
  If a long-term secret leaks, rotate or delete it: either one ends every session minted with it.
- **Key rotation.**
  1. Pin the current key explicitly (`s3.sts.active-key=k1`) on every replica.
  2. Add `s3.sts.key.k2` everywhere.
  3. Set `s3.sts.active-key=k2` everywhere.
  4. Remove `k1` once `s3.sts.max-duration-seconds` has passed.

  When a key is added without `s3.sts.active-key`, the previously active key stays active, so
  issuance does not stop mid-rotation. Each token uses a random 96-bit AES-GCM nonce, so a single
  key must seal far fewer than 2^32 tokens. Rotate the active key periodically, for example
  monthly, which keeps every key well inside that bound. Keep the credentials file as protected as
  the S3 secrets in it.
- **Transport.** The STS response carries a secret key, so serve the gateway over TLS
  (`tls.enabled=true`) or behind a TLS-terminating load balancer.
- **Upgrade order.**
  - Upgrade every gateway replica before enabling STS. An older gateway does not understand session
    tokens and answers `InvalidAccessKeyId`.
  - Enable STS, with the same keys, on every replica before handing out tokens. A replica with STS
    off answers `400 InvalidToken` for any session token.
  - Behaviour change, even with STS off (the default): a request signed with a long-term key that
    also carries `x-amz-security-token` now fails with `400 InvalidToken`. Older gateways ignored
    the header. Clients that leave a stale `AWS_SESSION_TOKEN` in their environment must drop it.
  - Turning STS off, or rolling back, invalidates all outstanding sessions.
- Session tokens, secrets and key material are never logged; the gateway logs only the issued
  access key id, principal, parent key id and expiration.

### Candybox → ZooKeeper

```properties
zookeeper.auth.scheme=digest
zookeeper.auth.credentials=candybox:change-me
zookeeper.acl.enabled=true         # defaults to true once a scheme is set
```

With ACLs on, every znode candybox creates is `CREATOR_ALL` — so **all candybox processes of one
cluster must authenticate as the same ZooKeeper identity**. For SASL (Kerberos/DIGEST-MD5) set
`CANDYBOX_JAAS_CONF` to a JAAS file with a `Client` section (see
`examples/security/jaas.conf.example`); that one section also authenticates BookKeeper's internal
ZooKeeper client. ZooKeeper client TLS uses ZooKeeper's standard system properties via
`CANDYBOX_EXTRA_OPTS` (`-Dzookeeper.client.secure=true ...`).

### Candybox → BookKeeper

Everything goes through the verbatim `bookkeeper.client.*` passthrough (BK's own camelCase keys —
via env, the suffix keeps its case: `CANDYBOX_BOOKKEEPER_CLIENT_tlsProvider`):

```properties
bookkeeper.client.clientAuthProviderFactoryClass=org.apache.bookkeeper.sasl.SASLClientProviderFactory
bookkeeper.client.tlsProvider=OpenSSL
bookkeeper.client.tlsTrustStoreType=PEM
bookkeeper.client.tlsTrustStore=/etc/candybox/tls/ca.crt
```

The bookie side (`bookieAuthProviderFactoryClass`, bookie TLS, the bookies' own ZooKeeper auth) is
configured in each bookie's `bookkeeper.conf` per the BookKeeper security docs — Candybox only
brings the client half.

### Admin API & metrics endpoints

Set `CANDYBOX_ADMIN_AUTH_TOKEN` on the admin API: every `/api/*` route (cluster state, box
browsing, uploads) then demands `Authorization: Bearer <token>`; `/healthz`, `/readyz` and the
static SPA shell stay open. The dashboard captures the token once from `/ui/?token=<token>`
(stored in localStorage, stripped from the URL; `/ui/?token=` clears it). Give the admin API an
explicit `CANDYBOX_ADMIN_CORS` origin instead of `*` when it serves anything but same-origin.
The listener serves HTTPS when the `tls.*` keys are set in its environment.

Node and gateway `/metrics` accept an optional guard: set `metrics.auth.token` (or
`CANDYBOX_METRICS_AUTH_TOKEN`) on the node/gateway, and give the admin API's scraper the same
value via `CANDYBOX_ADMIN_SCRAPE_TOKEN` (Prometheus: `authorization.credentials`). The
`/healthz`/`/readyz` probes stay unauthenticated plain-HTTP — they reveal only a boolean, and
Kubernetes probes them directly.

### Ledger password vs. authentication

`ledger.password` predates all of the above: it is BookKeeper's per-ledger access password, a
shared secret among the candybox nodes — keep it secret, but do not mistake it for user
authentication.

## Standalone dev/test mode

**For development and CI only; never use it for data you need.** `candybox-standalone`
(`bin/candybox-standalone` in the distribution, and the default command of the
`zetaplusae/candybox:<tag>-standalone` image) runs a whole cluster in one JVM, like `minio server`:
an embedded ZooKeeper, in-process BookKeeper bookies (`LocalBookKeeperCluster`), one storage node
and the SigV4 S3 gateway. It is meant as a drop-in S3 endpoint for test suites (Testcontainers,
GitHub Actions `services:`, a pytest fixture that spawns a binary).

- **Throwaway data.** Bookie and ZooKeeper data go to fresh directories under
  `CANDYBOX_STANDALONE_DATA_DIR` (the JVM temp directory when unset; `/opt/candybox/data` in the
  image), are not fsynced (`journalSyncData=false`), and are deleted on a clean shutdown. Every start
  is an empty cluster; there is no persistence across restarts. Mount a tmpfs there to keep the
  data in memory (`--tmpfs /opt/candybox/data:uid=10001,gid=10001`).
- **No redundancy.** One bookie by default, so every ledger uses quorum 1/1/1; with
  `CANDYBOX_STANDALONE_BOOKIES=N` ledgers use `N/N/majority`, all in the same process. One node, no
  failover.
- **Startup order.** BookKeeper/ZooKeeper, the node, the initial buckets, then the gateway, so
  `GET :9712/readyz` answering 200 means the initial buckets exist. The image's `HEALTHCHECK` probes
  `/readyz`. Startup takes a few seconds (well under Testcontainers' 60 s default).
- **Ports and exposure.** S3 on `9711` and gateway health/metrics on `9712` (the only ones the
  image exposes). The binary binds S3 to `127.0.0.1` by default; the image sets
  `CANDYBOX_S3_BIND=0.0.0.0:9711`. The node (`9709`) listens on loopback only, but its health
  server (`9710`), the embedded **ZooKeeper (`2181`) and the bookies (free ports) listen on all
  interfaces without authentication**. Inside a container that is contained; when you run the
  binary on a shared host, firewall those ports and move them if they clash. The launcher logs a
  warning while the well-known default secret is in use.
- **Stale data after a kill.** Data is deleted only on a clean shutdown (SIGTERM, Ctrl-C). A
  `kill -9` leaves its `zookeeper*`, `bookie*` and `localbookkeeper*` directories behind under the
  data directory; give each run its own `CANDYBOX_STANDALONE_DATA_DIR` and delete it afterwards.

| Variable | Default | Meaning |
|---|---|---|
| `CANDYBOX_S3_ACCESS_KEY` / `CANDYBOX_S3_SECRET_KEY` | `candybox` / `candyboxsecret` | The S3 credentials; the key maps to principal `User:<access key>`. |
| `CANDYBOX_S3_INITIAL_BUCKETS` | _(none)_ | Comma-separated buckets created before readiness, owned by the access key's principal (like SeaweedFS's `-bucket`). |
| `CANDYBOX_S3_REGION` | `us-east-1` | The region the gateway reports (for example for `?location`). |
| `CANDYBOX_S3_AUTH_ANY_REGION` | `true` | Accept SigV4 requests signed for any region, as test fixtures often sign with their own default. Set `false` to require `CANDYBOX_S3_REGION`. (The gateway's own default is `false`.) |
| `CANDYBOX_S3_AUTH_ENABLED` | `true` | Set `false` for an unauthenticated gateway. |
| `CANDYBOX_AUTH_CREDENTIALS_FILE` | _(generated)_ | Use your own credentials file (several `s3.key.*` accounts) instead of the generated one. `CANDYBOX_S3_ACCESS_KEY` then only names the owner of the initial buckets and must be in the file. |
| `CANDYBOX_S3_BIND` | `127.0.0.1:9711` (`0.0.0.0:9711` in the image) | The S3 listener. |
| `CANDYBOX_STANDALONE_DATA_DIR` | JVM temp dir | Where the throwaway data lives (`/opt/candybox/data` in the image). |
| `CANDYBOX_STANDALONE_BOOKIES` | `1` | In-process bookies. |
| `CANDYBOX_STANDALONE_ZK_PORT` / `_NODE_PORT` / `_NODE_HEALTH_PORT` / `_S3_HEALTH_PORT` | `2181` / `9709` / `9710` / `9712` | Internal ports. |
| `CANDYBOX_HEAP_OPTS` | `-Xms128m -Xmx512m` in the image | JVM heap for the single process. |

Other gateway and node keys keep their usual `CANDYBOX_*` overrides (for example
`CANDYBOX_PARTITIONS_PER_BOX_DEFAULT` or `CANDYBOX_MULTIPART_MIN_PART_BYTES`), except the addresses, ports
and ZooKeeper/BookKeeper locations, which the launcher always wires itself. Unlike a regular gateway,
the standalone launcher enables `s3.auth.any-region` by default (the signature itself is still
verified); set `CANDYBOX_S3_AUTH_ANY_REGION=false` to get the production behaviour. The
streamed-upload limits keep their defaults (`CANDYBOX_S3_STREAMED_UPLOADS_MAX=64` on the gateway,
`CANDYBOX_STREAMED_UPLOADS_MAX_OPEN=256` on the node); each running streamed upload (a body over
16 MiB) holds about 5 MiB of gateway heap, so with the image's 512 MiB heap lower
`CANDYBOX_S3_STREAMED_UPLOADS_MAX` if a test runs many large uploads at once.

## Known limitations / deferred work

- **Streaming on the wire:** a native protocol GET carries the whole object in one frame
  (≤ `max.frame.size.bytes`); a larger GET is refused unread with `LimitExceededException`, and the
  S3 gateway serves larger objects by streaming frame-sized range reads. Uploads are streamed
  (#248): an S3 PutObject or UploadPart body up to `s3.max-object-bytes` (default 5 GiB) is accepted,
  and one larger than a frame is forwarded to the key's owner in 4 MiB appends while it is
  verified, instead of being held in memory. Each such upload holds about 1 MiB of socket buffer
  plus one 4 MiB append on the gateway, and one 1 MiB chunk on the node; a node keeps at most
  `streamed.uploads.max.open` (default 256, env `CANDYBOX_STREAMED_UPLOADS_MAX_OPEN`) open streams
  (more get `503 SlowDown`) and aborts one idle for `streamed.uploads.idle.timeout.millis`
  (default 300000, 5 minutes; env `CANDYBOX_STREAMED_UPLOADS_IDLE_TIMEOUT_MILLIS`). Keep the
  node's idle timeout above the gateway's body idle timeout (a gateway logs a WARN at startup when
  its timeout is not below the nodes' 300 s default). The node's `/metrics` exports `candybox_upload_streams_open`,
  `candybox_upload_streams_opened_total`, `candybox_upload_streams_expired_total` and
  `candybox_upload_streams_refused_total`. Each streamed write uses a Syrup ledger of its own, so a
  multipart upload of large parts creates about one ledger per part (as many as its Syrup
  rollovers). **Gateway threads (#276):** a streamed upload reads its body at the client's pace,
  so each runs on a thread of its own rather than on the `s3.worker-threads` pool; slow or stalled
  uploads therefore never delay other connections' GETs, HEADs or small PUTs. A gateway runs at
  most `s3.streamed-uploads.max` (default 64, env `CANDYBOX_S3_STREAMED_UPLOADS_MAX`) at once;
  one more gets `503 SlowDown` (with `Retry-After: 1`) before its body is read, and the connection
  closes after draining at most 4 MiB of it. Size the cap so that cap × gateways stays below the
  nodes' `streamed.uploads.max.open`, and so that about 5 MiB of memory per upload fits the
  gateway's heap. The gateway's `/metrics` exports `candybox_s3_streamed_uploads_active`,
  `candybox_s3_streamed_uploads_max`, `candybox_s3_streamed_uploads_started_total` and
  `candybox_s3_streamed_uploads_rejected_total`; a rising rejected count means the cap (or the
  client concurrency) needs attention. A client that sends no body bytes for
  `s3.streamed-uploads.idle-timeout-ms` (default 120000, env
  `CANDYBOX_S3_STREAMED_UPLOADS_IDLE_TIMEOUT_MS`) gets `400 RequestTimeout`; there is no
  minimum-throughput limit, so a client trickling bytes holds its upload slot until it finishes.
  A malformed chunked body gets `400 InvalidRequest` and the connection closes. An upload in flight during a partition handover
  or node restart fails with `503 ServiceUnavailable`, and the client retries it. A signed upload
  over one frame must send `x-amz-content-sha256` (the AWS SDKs do), and a checksum trailer must
  be declared in `x-amz-trailer`. **Upgrade order:** upgrade every node before any gateway. An
  older node drops the connection on the streaming opcodes, so a large upload through a new
  gateway fails with a retriable `503 ServiceUnavailable` (nothing is published) until the key's
  owner is upgraded; uploads that
  fit in one frame are unaffected. Rolling the gateway back restores the one-frame limit.
- **No server-side encryption (S3 gateway):** data is stored unencrypted, and the gateway rejects
  SSE requests instead of ignoring them. SSE-S3 / SSE-KMS headers on PutObject, CopyObject and
  CreateMultipartUpload return `501 NotImplemented`. SSE-C headers, an unknown algorithm, or KMS
  parameters without `x-amz-server-side-encryption: aws:kms` return `400 InvalidArgument`.
  **Upgrade note:** earlier gateways accepted these headers with 200 and stored plaintext. Most
  clients send no SSE headers by default. Clients that are configured to send them fail every
  write after the upgrade. Examples are Hadoop S3A `fs.s3a.encryption.algorithm`, Iceberg
  `s3.sse.type`, object_store `AWS_SERVER_SIDE_ENCRYPTION`, rclone `server_side_encryption`, and
  the Terraform S3 backend `encrypt = true`. Remove the SSE setting from those clients, and use
  disk- or volume-level encryption on the bookies if you need data encrypted at rest. Rolling the
  gateway back restores the old behaviour: the request is accepted and the data is stored
  unencrypted.
- **Automatic failover needs the balancer:** with `balancerIntervalMillis = 0`, a crashed owner's
  partitions are served again only when some node calls `openPartition`/`openBox`.
- **Fixed partition count per Box:** set at creation, no re-partitioning; ordered listings
  scatter-gather every partition per page.
- **Distributed compaction offload:** the owner produces and commits its own compactions; offloading
  output production to non-owners under a ZK task lease is future work.
- **GC enumeration backstop** and **Syrup defragmentation** (see above).
- **Real multi-bookie chaos testing:** the opt-in [initial failure harness](compat/chaos/README.md)
  exercises separate containers on one host and records acknowledged-write histories. Its remaining
  GC, rename, network, retry and mixed-version gates are explicit; it is not production durability
  proof. Deterministic fake/embedded fault tests remain complementary.

### Ledger enumeration backstop

`ledger.enumeration.grace.millis` (`CANDYBOX_LEDGER_ENUMERATION_GRACE_MILLIS`) opts in to
allocation-epoch tracking and reconciliation; `0` (the default) disables it. Use a long interval,
for example `86400000` (24 hours). Enable it consistently on every node after upgrading the
whole cluster; mixed-version or mixed-setting operation is unsupported. Existing format-v1
manifest pointers must first be upgraded by a normal recovery with enumeration disabled; enabling
it rejects a pointer without an exact incarnation match. Manifest pointer v2 keeps v1 readable. Do not turn it off while
backup capture depends on retention pins. Box descriptors now use format v2 (v1 remains readable).

Owners rotate through normal fenced recovery at this interval. The elected balancer enumerates
at most 1024 ledgers per minute (or per grace interval when shorter), with a durable cursor.
Each scan cycle captures an upper ledger-ID boundary, so continued allocations cannot starve
previously held ledgers or physical-delete retries. Cursor format v2 reads v1 cursors safely. Recovery pins the complete retained set
before retiring predecessor allocation epochs. Failed/ambiguous pointer publication leaves epochs
active until a successor recovers the actual pointer. Active or missing epochs, legacy untagged
allocations, unknown roles, and unavailable coordination block deletion. This does not rely on
read-open manifest tails or on expiring owner reports. The price is periodic owner recovery and
coordination writes for roots and cross-partition imports.

`CandyboxNode.enumerationReport()` and the `candybox_ledger_enumeration_*` gauges expose the last
pass's candidate, held, deleted and error counts and oldest candidate age in milliseconds.
`LedgerRetention.inspect(id, grace)` explains an individual ledger's incarnation, allocation epoch,
known pins and hold reason; `reconcile(grace, limit, true)` performs a report-only pass.
Deletion claims are permanent: physical delete errors retry on later cursor passes and no new
reference or backup pin can resurrect a claimed id. Backlog latency depends on cluster ledger count
and the configured interval; inspect held roots before increasing enumeration frequency.

Backup integrations must call `node.retention().pinBackup(backupId, ids)` **before** capturing any
root or copying bytes, abort capture if pinning fails, and release pins only when the backup no
longer needs the live ledgers. Partial/ambiguous pin operations retain data conservatively; retry
release with the same inventory. This supplies the retention interface for #166, not a backup or
restore implementation. Relay pins and destination-epoch transfer pins use the same deletion CAS
as backups. An expired delayed consumer either pins before a claim and keeps bytes alive until
its destination epoch is recovered, or fails before appending its locator.

This backstop does not migrate legacy allocations into collectible epochs, nor replace #60's
Box-deletion journal. For a deleted incarnation the reconciler closes allocation admission with a CAS, recover-fences
all registered WAL/manifest writers (including unpublished candidates), then durably retires the
epoch. A failed fence leaves it closing and held for retry. A creator must register a WAL/manifest
before handing its handle to the engine; admission loss seals the new handle and rejects it.
Operator diagnosis must not manually retire an epoch while a writer might publish.

Sealed WAL/manifest handles remove their writer registrations only after sealing succeeds. Epoch
writer records are bounded to 4096 outstanding IDs (under 64 KiB for valid ledger IDs); maintenance
rotates early at 1024 outstanding registrations. Failed seal/coordination cleanup retains roots.
Run the balancer or compaction maintenance worker for automatic rotation; with both intervals zero,
maintenance is manual and operators must drive `runBalancerOnce()`. Hitting the outstanding-writer
bound applies backpressure until rotation rather than exceeding ZooKeeper's znode limit.

## Managed namespace lifecycle

See [the namespace lifecycle contract](docs/design/namespace-lifecycle.md) for
owner-admission timestamps, atomic renewal/retirement, native examples, resource
overhead, bounded cleanup, error/retry semantics and upgrade/rollback limits.
