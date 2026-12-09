/*
 * Copyright (c) 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package me.predatorray.candybox.lsm.engine;

import me.predatorray.candybox.common.namespace.NamespaceKeys;
import me.predatorray.candybox.common.namespace.NamespaceState;
import me.predatorray.candybox.common.namespace.NamespaceOperation;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import me.predatorray.candybox.bookkeeper.LedgerConfig;
import me.predatorray.candybox.bookkeeper.LedgerStore;
import me.predatorray.candybox.bookkeeper.ReadableLedger;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.Clock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.HybridLogicalClock;
import me.predatorray.candybox.common.LocatorExtension;
import me.predatorray.candybox.common.LocatorType;
import me.predatorray.candybox.common.Mutation;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.RangeTombstone;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.Validation;
import me.predatorray.candybox.common.concurrent.BoundedLruCache;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.config.LedgerRole;
import me.predatorray.candybox.common.exception.BusyException;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.NotOwnerException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.common.exception.SourceTooSmallException;
import me.predatorray.candybox.lsm.iterator.MergingIterator;
import me.predatorray.candybox.lsm.iterator.ReopeningIterator;
import me.predatorray.candybox.lsm.manifest.Manifest;
import me.predatorray.candybox.lsm.manifest.ManifestEdit;
import me.predatorray.candybox.lsm.manifest.ManifestState;
import me.predatorray.candybox.lsm.manifest.MultipartUploadState;
import me.predatorray.candybox.lsm.manifest.RenameIntent;
import me.predatorray.candybox.lsm.manifest.RenameReceipt;
import me.predatorray.candybox.lsm.memtable.Memtable;
import me.predatorray.candybox.lsm.sstable.SSTableMeta;
import me.predatorray.candybox.lsm.sstable.SSTableReader;
import me.predatorray.candybox.lsm.sstable.SSTableWriter;
import me.predatorray.candybox.lsm.syrup.SyrupManager;
import me.predatorray.candybox.lsm.syrup.SyrupReader;
import me.predatorray.candybox.lsm.syrup.SyrupWriteResult;
import me.predatorray.candybox.lsm.wal.WalEntry;
import me.predatorray.candybox.lsm.wal.WriteAheadLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The single-Box LSM storage engine: the Phase 1 deliverable wiring memtable + WAL + L0 SSTable flush
 * + Syrup chunking + the merged read path under LWW with HLC timestamps and tombstones.
 *
 * <p>One node owns a Box at a time and serializes its writes here. Writes take a write lock (so the
 * owner stamps HLC and appends to the WAL in order); reads take a read lock and resolve a key to the
 * highest-HLC locator across the active memtable and the L0 SSTables, then stream the bytes from
 * Syrups. A single fenced owner serializing all writes makes the Box effectively per-key linearizable
 * on the owner (see DESIGN.md).
 *
 * <p>This engine is networkless (Phase 1); the server wraps it with transport/routing in Phase 2.
 * Multi-level compaction is available via {@link #applyCompaction} but is not scheduled here (Phase 3).
 */
public final class BoxEngine implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(BoxEngine.class);
    private static final int IDEMPOTENCY_CACHE_SIZE = 1024;

    private final BoxName box;
    private final CandyboxConfig config;
    private final LedgerStore ledgerStore;
    private final HybridLogicalClock hlc;
    private final Clock clock;

    private final SyrupManager syrupManager;
    private final SSTableWriter sstableWriter;
    private final SyrupReader syrupReader;
    private final Manifest manifest;

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private volatile Memtable active = new Memtable();
    private WriteAheadLog wal;
    private final ConcurrentMap<Long, SSTableReader> readers = new ConcurrentHashMap<>();

    // Syrup ledgers no longer referenced by any SSTable/memtable, awaiting GC: id -> first-seen-orphan.
    private final ConcurrentMap<Long, Long> pendingOrphanSyrups = new ConcurrentHashMap<>();

    // Syrups this owner created or zero-copy-put since the last flush, joined to the live set by the next
    // flush even if nothing then references them (the Candy was overwritten, or its write failed), so
    // GC sees them; held for siblings' GC until then (heldSyrups). Guarded by the write lock, which
    // every Syrup write holds.
    private final Set<Long> unflushedSyrups = new LinkedHashSet<>();

    // Open staged writes (streamed uploads, and buffered PUTs / parts above
    // syrupDedicatedThresholdBytes): their Syrups count as referenced until commit or abort, which
    // hands them to unflushedSyrups. Guarded by the write lock. closed is written under the write
    // lock and volatile so staged appends, which run outside the lock, can check it.
    private final Set<StagedWrite> openStaged = new LinkedHashSet<>();
    private volatile boolean closed;

    // Destination commit decisions survive independently of mutable user keys. Guarded by lock.
    // Reserve most of BookKeeper's default 5 MiB entry for the remaining checkpoint metadata.
    // Admission happens before the destination WAL append, so ACK cleanup can always rotate it.
    private static final int MAX_RENAME_RECEIPT_BYTES = 1 << 20;
    private static final int MAX_RENAME_RECEIPTS = 1024;
    private final Map<String, RenameReceipt> renameReceipts = new LinkedHashMap<>();

    // Lightweight operational counters (snapshotted via stats()).
    private final AtomicLong putCount = new AtomicLong();
    private final AtomicLong deleteCount = new AtomicLong();
    private final AtomicLong getCount = new AtomicLong();
    private final AtomicLong headCount = new AtomicLong();
    private final AtomicLong listCount = new AtomicLong();
    private final AtomicLong flushCount = new AtomicLong();
    private final AtomicLong compactionCount = new AtomicLong();
    private final AtomicLong stallRejectionCount = new AtomicLong();

    // Bounded idempotency cache: token -> already-applied result, so a retried put is a no-op.
    private final BoundedLruCache<String, CandyMetadata> idempotencyCache =
            new BoundedLruCache<>(IDEMPOTENCY_CACHE_SIZE);

    private BoxEngine(BoxName box, CandyboxConfig config, LedgerStore ledgerStore,
                      HybridLogicalClock hlc, Clock clock, Manifest manifest, WriteAheadLog wal) {
        this.box = box;
        this.config = config;
        this.ledgerStore = ledgerStore;
        this.hlc = hlc;
        this.clock = clock;
        this.manifest = manifest;
        this.wal = wal;
        this.syrupManager = new SyrupManager(ledgerStore, config, ledgerConfig(LedgerRole.SYRUP),
                unflushedSyrups::add);
        this.sstableWriter = new SSTableWriter(ledgerStore, config.bloomBitsPerKey());
        this.syrupReader = new SyrupReader(ledgerStore);
    }

    /**
     * Boots a brand-new Box: fresh manifest and WAL, empty memtable.
     *
     * @param fencingToken this owner's lease fencing token, stamped into every manifest edit
     */
    public static BoxEngine createNew(BoxName box, CandyboxConfig config, LedgerStore ledgerStore,
                                      int nodeId, Clock clock, long fencingToken) {
        HybridLogicalClock hlc = new HybridLogicalClock(nodeId, clock, config.maxClockSkewMillis());
        Manifest manifest = Manifest.createNew(ledgerStore, roleConfig(config, ledgerStore, box,
                LedgerRole.MANIFEST), fencingToken);
        WriteAheadLog wal = WriteAheadLog.create(ledgerStore, roleConfig(config, ledgerStore, box,
                LedgerRole.WAL));
        // Record the initial WAL id so a future owner can always find and fence it.
        manifest.apply(ManifestEdit.builder().newWalLedgerId(wal.ledgerId()).build());
        return new BoxEngine(box, config, ledgerStore, hlc, clock, manifest, wal);
    }

    /**
     * Recovers ownership of a Box on handover: replays the prior owner's manifest and WAL (fencing
     * both), flushes the replayed WAL to an L0 SSTable, and — critically — advances the HLC past
     * the maximum HLC durably recorded so a regressed wall clock cannot stamp a newer write with a
     * lower timestamp.
     *
     * @param priorManifestLedgerId the prior owner's manifest ledger id
     * @param fencingToken          this owner's lease fencing token; a stale (lower) token is rejected
     */
    public static BoxEngine recover(BoxName box, CandyboxConfig config, LedgerStore ledgerStore,
                                    int nodeId, Clock clock, long priorManifestLedgerId,
                                    long fencingToken) {
        HybridLogicalClock hlc = new HybridLogicalClock(nodeId, clock, config.maxClockSkewMillis());
        Manifest manifest = Manifest.recover(ledgerStore,
                roleConfig(config, ledgerStore, box, LedgerRole.MANIFEST), priorManifestLedgerId,
                fencingToken);
        WriteAheadLog newWal = null;
        BoxEngine engine = null;
        try {
            ManifestState state = manifest.current();
            Memtable memtable = new Memtable();
            // Every replayed write's Syrups, overwritten ones included: the prior owner tracked
            // those only in memory, so the recovery flush adds them to the live set for GC.
            Set<Long> replayedSyrups = new LinkedHashSet<>();
            Hlc highWater = state.maxHlc();
            long priorWalId = state.walLedgerId();
            Map<String, RenameReceipt> recoveredReceipts = new LinkedHashMap<>(state.renameReceipts());
            int replayedEntries = 0;
            if (priorWalId >= 0) {
                // recover-open fences the prior WAL so a resurrected old owner cannot keep appending.
                ReadableLedger priorWal = ledgerStore.recoverOpen(priorWalId);
                WriteAheadLog.ReplayResult replay;
                try {
                    replay = WriteAheadLog.replay(priorWal);
                } finally {
                    priorWal.close();
                }
                replayedEntries = replay.entries().size();
                for (WalEntry e : replay.entries()) {
                    if (e instanceof WalEntry.RangeDelete rd) {
                        memtable.delete(rd.tombstone());
                    } else {
                        if (e instanceof WalEntry.RenamePut rename) {
                            recoveredReceipts.put(rename.receipt().token(), rename.receipt());
                        }
                        List<Mutation> mutations = e instanceof WalEntry.PointMutation pm
                                ? List.of(pm.mutation()) : e instanceof WalEntry.RenamePut rename
                                ? List.of(rename.mutation()) : ((WalEntry.Batch) e).mutations();
                        for (Mutation mutation : mutations) {
                            memtable.put(mutation);
                            for (SegmentRef seg : mutation.locator().segments()) {
                                replayedSyrups.add(seg.syrupId());
                            }
                        }
                    }
                }
                if (replay.maxHlc().isAfter(highWater)) {
                    highWater = replay.maxHlc();
                }
            }
            // The WAL alone is not enough: right after a flush it is empty and the newest HLCs live
            // only in SSTables, which the manifest's high-water mark covers.
            if (highWater.isAfter(Hlc.MIN)) {
                try {
                    hlc.observe(highWater);
                } catch (IllegalStateException e) {
                    throw new IllegalStateException("Cannot recover box " + box + ": recorded HLC "
                            + highWater + " (manifest high-water " + state.maxHlc() + ") leads the"
                            + " local clock by more than maxClockSkewMillis; fix the clock or raise"
                            + " the limit", e);
                }
            }

            newWal = WriteAheadLog.create(ledgerStore,
                    roleConfig(config, ledgerStore, box, LedgerRole.WAL));
            engine = new BoxEngine(box, config, ledgerStore, hlc, clock, manifest, newWal);
            engine.renameReceipts.putAll(recoveredReceipts);
            engine.openReadersFor(state);
            // The prior manifest and WAL are superseded by this one: the rotation below leaves the
            // prior WAL unreachable, so a non-empty replay is flushed to L0 in the same edit, or the
            // next owner would lose it (#63). This edit only takes effect if the manifest pointer
            // moves here, and nothing reads a superseded manifest or WAL again.
            long now = clock.currentTimeMillis();
            Map<Long, Long> superseded = new LinkedHashMap<>();
            superseded.put(priorManifestLedgerId, now);
            if (priorWalId >= 0) {
                superseded.put(priorWalId, now);
            }
            if (memtable.isEmpty()) {
                manifest.apply(ManifestEdit.builder().newWalLedgerId(newWal.ledgerId())
                        .maxHlc(highWater).addedPendingDeletes(superseded)
                        .addedRenameReceipts(new ArrayList<>(recoveredReceipts.values())).build());
            } else {
                L0Table table = engine.writeL0(memtable);
                Set<Long> syrups = new LinkedHashSet<>(table.syrups());
                syrups.addAll(replayedSyrups);
                manifest.apply(ManifestEdit.flush(table.meta(), syrups, newWal.ledgerId(), highWater)
                        .withAddedPendingDeletes(superseded)
                        .withRenameReceipts(new ArrayList<>(recoveredReceipts.values())));
                engine.readers.put(table.meta().ledgerId(),
                        new SSTableReader(ledgerStore, table.meta().ledgerId()));
                engine.flushCount.incrementAndGet();
                LOG.info("Recovery flushed {} replayed entries of box {} to SSTable ledger {}",
                        replayedEntries, box, table.meta().ledgerId());
            }
            // Catch Syrups already orphaned before this handover (e.g. by a prior owner that crashed
            // pre-GC) so they are not leaked.
            engine.lock.writeLock().lock();
            try {
                engine.recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
            } finally {
                engine.lock.writeLock().unlock();
            }
            return engine;
        } catch (RuntimeException e) {
            // The pointer never moves here, so nothing references this owner's ledgers; they leak
            // (#105), but their handles must not.
            try {
                if (engine != null) {
                    engine.close();
                } else {
                    if (newWal != null) {
                        newWal.close();
                    }
                    manifest.close();
                }
            } catch (RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    private void openReadersFor(ManifestState state) {
        for (SSTableMeta table : state.tables()) {
            readers.put(table.ledgerId(), new SSTableReader(ledgerStore, table.ledgerId()));
        }
    }

    public BoxName box() {
        return box;
    }

    /** The id of the manifest ledger this owner writes to (used to hand off to the next owner). */
    public long manifestLedgerId() {
        return manifest.ledgerId();
    }

    // ---- managed namespaces (trusted callers must enforce managed Box isolation) -------------

    private boolean namespaceUncertain;
    private final AtomicLong namespaceRenewals = new AtomicLong();
    private final AtomicLong namespaceRejectedClaims = new AtomicLong();
    private final AtomicLong namespaceRetirements = new AtomicLong();
    private final AtomicLong namespaceCleanupBatches = new AtomicLong();
    private final AtomicLong namespaceCleanupItems = new AtomicLong();
    private final AtomicLong namespaceFailures = new AtomicLong();

    public record NamespaceResult(String outcome,
            NamespaceState state,
            byte[] data, List<String> keys, String cursor) {
        public NamespaceResult(String outcome,
                NamespaceState state) {
            this(outcome, state, new byte[0], List.of(), null);
        }
    }

    /** One owner-fenced operation; all data and lifecycle publication share this engine's lock. */
    public NamespaceResult namespace(
            NamespaceOperation operation,
            String address, String key, byte[] data, long ttl, long expectedVersion,
            int pageSize, String cursor, int maxReadBytes) {
        var op = java.util.Objects.requireNonNull(operation);
        if (pageSize < 1 || pageSize > 128) {
            throw new ValidationException("Namespace page size must be 1..128");
        }
        String life = op == NamespaceOperation.ENUMERATE
                ? null : NamespaceKeys.lifecycle(address);
        String prefix = life == null ? "l/"
                : NamespaceKeys.prefix(address);
        CandyKey item = null;
        if (op == NamespaceOperation.PUT
                || op == NamespaceOperation.GET
                || op == NamespaceOperation.DELETE) {
            item = CandyKey.of(NamespaceKeys.item(address, key));
            Validation.checkCandyKey(item, config.sizeLimits());
        }
        if (life != null) {
            Validation.checkCandyKey(CandyKey.of(life), config.sizeLimits());
        }
        if (cursor != null && !cursor.startsWith(prefix)) {
            throw new ValidationException("Cursor is outside namespace");
        }
        if (op == NamespaceOperation.CREATE
                && (ttl < 1 || ttl > 365L * 24 * 60 * 60 * 1000)) {
            throw new ValidationException("Namespace TTL must be 1ms..365 days");
        }
        if (op == NamespaceOperation.PUT) {
            java.util.Objects.requireNonNull(data, "data");
            Validation.checkCandySize(data.length, config.sizeLimits());
        }
        lock.writeLock().lock();
        try {
            if (namespaceUncertain) {
                throw new IllegalStateException("Namespace outcome unknown; owner recovery required");
            }
            if (life == null) {
                var page = listCandies(prefix, cursor, pageSize);
                return new NamespaceResult("OK", null, new byte[0],
                        page.entries().stream().map(e -> e.key().value()).toList(), page.nextStartAfter());
            }
            var existing = resolveLiveLocked(CandyKey.of(life));
            var state = existing.map(l ->
                    NamespaceState.from(l.userMetadata()))
                    .orElse(null);
            if (op == NamespaceOperation.CREATE) {
                if (state != null) { return new NamespaceResult("EXISTS", state); }
                long now = namespaceNow();
                state = new NamespaceState(
                        1, now, ttl, Math.addExact(now, ttl), false);
                namespaceCommit(List.of(namespaceLifecycle(life, state)));
                return new NamespaceResult("OK", state);
            }
            if (state == null) { return new NamespaceResult("MISSING", null); }
            if (op == NamespaceOperation.CLAIM_EXPIRY) {
                if (state.retired()) { return new NamespaceResult("RETIRED", state); }
                if (state.version() != expectedVersion) {
                    namespaceRejectedClaims.incrementAndGet();
                    return new NamespaceResult("STALE", state);
                }
                if (namespaceNow() < state.expiresAtMillis()) { return new NamespaceResult("NOT_DUE", state); }
                state = namespaceRetire(life, state);
                return new NamespaceResult("RETIRED", state);
            }
            if (op == NamespaceOperation.CLEANUP) {
                if (!state.retired()) { return new NamespaceResult("NOT_RETIRED", state); }
                var result = namespaceDeletePage(prefix, null, pageSize, state);
                namespaceCleanupBatches.incrementAndGet();
                return result;
            }
            if (state.retired()) { return new NamespaceResult("EXPIRED", state); }
            if (namespaceNow() >= state.expiresAtMillis()) {
                state = namespaceRetire(life, state);
                return new NamespaceResult("EXPIRED", state);
            }
            switch (op) {
                case PUT -> {
                    rejectIfStalled();
                    SyrupWriteResult written = syrupManager.writeCandy(new ByteArrayInputStream(data));
                    // Payload append may block past the deadline. Recheck before the commit decision.
                    long now = namespaceNow();
                    if (now >= state.expiresAtMillis()) {
                        state = namespaceRetire(life, state);
                        return new NamespaceResult("EXPIRED", state);
                    }
                    var renewed = new NamespaceState(
                            Math.addExact(state.version(), 1), state.createdAtMillis(),
                            state.idleTtlMillis(), Math.addExact(now, state.idleTtlMillis()), false);
                    CandyLocator locator = CandyLocator.singlePart(hlc.tick(), written.contentLength(),
                            config.sizeLimits().chunkSizeBytes(), null, Map.of(), written.crc32c(),
                            now, written.segments(), ObjectAcl.NONE);
                    namespaceCommit(List.of(new Mutation(item, locator), namespaceLifecycle(life, renewed)));
                    namespaceRenewals.incrementAndGet();
                    return new NamespaceResult("OK", renewed);
                }
                case GET -> {
                    var locator = resolveLiveLocked(item);
                    if (locator.isEmpty()) { return new NamespaceResult("ITEM_MISSING", state); }
                    checkReadSize(locator.get().contentLength(), maxReadBytes);
                    return new NamespaceResult("OK", state, getCandy(item), List.of(), null);
                }
                case DELETE -> {
                    namespaceCommit(List.of(new Mutation(item,
                            CandyLocator.tombstone(hlc.tick(), namespaceNow()))));
                    return new NamespaceResult("OK", state);
                }
                case LIST -> {
                    var page = listCandies(prefix, cursor, pageSize);
                    return new NamespaceResult("OK", state, new byte[0],
                            page.entries().stream().map(e ->
                                    NamespaceKeys.decode(
                                            e.key().value().substring(prefix.length()))).toList(),
                            page.nextStartAfter());
                }
                case CLEAR -> { return namespaceDeletePage(prefix, cursor, pageSize, state); }
                case HEAD -> { return new NamespaceResult("OK", state); }
                default -> throw new ValidationException("Unsupported namespace action");
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private long namespaceNow() {
        return Math.max(0, Math.max(clock.currentTimeMillis(), hlc.peek().physicalMillis()));
    }

    private Mutation namespaceLifecycle(String key,
            NamespaceState state) {
        return new Mutation(CandyKey.of(key), new CandyLocator(hlc.tick(), LocatorType.PUT,
                null, state.metadata(), namespaceNow(), List.of(), ObjectAcl.NONE));
    }

    private NamespaceState namespaceRetire(String life,
            NamespaceState state) {
        var retired = new NamespaceState(state.version(),
                state.createdAtMillis(), state.idleTtlMillis(), state.expiresAtMillis(), true);
        namespaceCommit(List.of(namespaceLifecycle(life, retired)));
        namespaceRetirements.incrementAndGet();
        return retired;
    }

    private NamespaceResult namespaceDeletePage(String prefix, String cursor, int pageSize,
            NamespaceState state) {
        int batchLimit = Math.max(1, (int) ((me.predatorray.candybox.lsm.wal.WalEntrySerializer.MAX_BATCH_BYTES - 1024L)
                / ((long) config.sizeLimits().maxCandyKeyBytes() + 128)));
        var page = listCandies(prefix, cursor, Math.min(pageSize, batchLimit));
        List<Mutation> deletes = new ArrayList<>();
        for (var entry : page.entries()) {
            deletes.add(new Mutation(entry.key(), CandyLocator.tombstone(hlc.tick(), namespaceNow())));
        }
        if (!deletes.isEmpty()) {
            namespaceCommit(deletes);
            if (state.retired()) { namespaceCleanupItems.addAndGet(deletes.size()); }
        }
        return new NamespaceResult("OK", state, new byte[0], List.of(), page.nextStartAfter());
    }

    private void namespaceCommit(List<Mutation> mutations) {
        rejectIfStalled();
        // Serialize before append: deterministic bounds errors must not poison service.
        for (Mutation mutation : mutations) {
            me.predatorray.candybox.common.serial.CandyLocatorSerializer.serialize(
                    mutation.locator(), config.sizeLimits().maxLocatorBytes());
        }
        var batch = WalEntry.batch(mutations);
        me.predatorray.candybox.lsm.wal.WalEntrySerializer.serialize(batch);
        try {
            wal.append(batch);
            for (Mutation mutation : mutations) { active.put(mutation); }
            maybeFlushLocked();
        } catch (RuntimeException | Error failure) {
            namespaceUncertain = true;
            namespaceFailures.incrementAndGet();
            throw failure;
        }
    }

    // ---- writes ----------------------------------------------------------------------------

    /**
     * Stores a Candy. The owner stamps the HLC, streams bytes into Syrups, appends the locator to the
     * WAL, and applies it to the memtable.
     *
     * @param idempotencyToken optional client token to dedupe retried writes (may be null)
     * @return metadata for the stored Candy
     */
    public CandyMetadata putCandy(CandyKey key, InputStream data, String contentType,
                                  Map<String, String> userMetadata, String idempotencyToken) {
        return putCandy(key, data, contentType, userMetadata, idempotencyToken, ObjectAcl.NONE);
    }

    /**
     * {@link #putCandy(CandyKey, InputStream, String, Map, String)} stamping the object's owner and
     * ACL grants into the locator (format v3). Pass {@link ObjectAcl#NONE} for unowned writes.
     */
    public CandyMetadata putCandy(CandyKey key, InputStream data, String contentType,
                                  Map<String, String> userMetadata, String idempotencyToken,
                                  ObjectAcl acl) {
        return putCandy(key, data, contentType, userMetadata, idempotencyToken, acl,
                CandyPrecondition.NONE);
    }

    /**
     * Conditional put: {@code precondition} is evaluated against {@code key}'s live version under
     * the write lock, before any byte is written, so the check and the commit are atomic.
     *
     * @throws PreconditionFailedException if the precondition does not hold (nothing is written)
     */
    public CandyMetadata putCandy(CandyKey key, InputStream data, String contentType,
                                  Map<String, String> userMetadata, String idempotencyToken,
                                  ObjectAcl acl, CandyPrecondition precondition) {
        return putCandy(key, data, contentType, userMetadata, ObjectHeaders.EMPTY, idempotencyToken,
                acl, precondition);
    }

    /**
     * Conditional put also storing the standard object headers ({@code Cache-Control},
     * {@code Content-Disposition}, ...; locator v4 field 2), bounded by
     * {@link ObjectHeaders#MAX_BYTES}.
     */
    public CandyMetadata putCandy(CandyKey key, InputStream data, String contentType,
                                  Map<String, String> userMetadata, ObjectHeaders headers,
                                  String idempotencyToken, ObjectAcl acl,
                                  CandyPrecondition precondition) {
        return putCandy(key, data, contentType, userMetadata, headers, ObjectTags.EMPTY,
                idempotencyToken, acl, precondition);
    }

    /**
     * Conditional put also storing the standard object headers and the object's tag set
     * ({@code x-amz-tagging}; locator v4 field 3), validated against the S3 tag limits.
     */
    public CandyMetadata putCandy(CandyKey key, InputStream data, String contentType,
                                  Map<String, String> userMetadata, ObjectHeaders headers,
                                  ObjectTags tags, String idempotencyToken, ObjectAcl acl,
                                  CandyPrecondition precondition) {
        Validation.checkCandyKey(key, config.sizeLimits());
        CandyPrecondition condition = CandyPrecondition.orNone(precondition);
        Validation.checkUserMetadata(userMetadata, config.sizeLimits());
        ObjectHeaders objectHeaders = ObjectHeaders.orEmpty(headers);
        objectHeaders.validate();
        ObjectTags objectTags = ObjectTags.orEmpty(tags);
        objectTags.validate();
        CandyMetadata cached = idempotentResult(idempotencyToken);
        if (cached != null) {
            return cached;
        }
        Map<String, String> metadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
        Body body = classify(data);
        if (body.dedicated()) {
            return putCandyDedicated(key, body.in(), contentType, metadata, objectHeaders,
                    objectTags, idempotencyToken, acl, condition);
        }
        data = body.in();

        lock.writeLock().lock();
        try {
            CandyMetadata replay = idempotentResult(idempotencyToken);
            if (replay != null) {
                return replay;
            }
            rejectIfStalled();
            checkPreconditionLocked(key, condition);
            SyrupWriteResult written = syrupManager.writeCandy(data);
            Validation.checkCandySize(written.contentLength(), config.sizeLimits());

            Hlc stamp = hlc.tick();
            CandyLocator locator = CandyLocator.singlePart(stamp, written.contentLength(),
                    config.sizeLimits().chunkSizeBytes(), contentType, metadata, written.crc32c(),
                    clock.currentTimeMillis(), written.segments(), acl,
                    ObjectEtag.singlePart(ObjectEtag.fromHex(written.md5Hex())), objectHeaders,
                    objectTags);
            Mutation mutation = new Mutation(key, locator);
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();

            CandyMetadata result = CandyMetadata.from(locator);
            if (idempotencyToken != null) {
                idempotencyCache.put(idempotencyToken, result);
            }
            putCount.incrementAndGet();
            return result;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * A PUT body larger than {@link CandyboxConfig#syrupDedicatedThresholdBytes()}: its bytes go to
     * Syrups of its own through a staged write, outside the write lock, so the chunk appends,
     * CRC32C and MD5 do not block the partition's other requests. The lock is taken only to commit
     * (idempotency, stall and precondition re-checks, HLC stamp, WAL append, memtable), exactly as
     * {@link #commitStagedPut} does for a streamed upload.
     */
    private CandyMetadata putCandyDedicated(CandyKey key, InputStream data, String contentType,
                                            Map<String, String> metadata, ObjectHeaders headers,
                                            ObjectTags tags, String idempotencyToken,
                                            ObjectAcl acl, CandyPrecondition condition) {
        // Fail fast before writing any byte, like the locked path; all three are checked again at
        // commit, under the write lock, which is what makes the check and the commit atomic.
        lock.readLock().lock();
        try {
            checkNotClosed();
            rejectIfStalled();
            checkPreconditionLocked(key, condition);
        } finally {
            lock.readLock().unlock();
        }
        StagedWrite write = beginStagedWrite();
        writeStaged(write, data);
        // The same locator fields as the locked path: every one is passed through explicitly.
        return commitStagedPut(write, key, contentType, metadata, headers, tags,
                idempotencyToken, acl, condition);
    }

    /** A request body, and whether it is large enough for the dedicated (unlocked) write path. */
    private record Body(InputStream in, boolean dedicated) {
    }

    /**
     * Whether {@code data} is longer than the dedicated-write threshold. A
     * {@link ByteArrayInputStream} (every request the node serves) reports its exact length; any
     * other stream (only embedded callers pass one) is read up to one byte past the threshold
     * into a heap buffer (so up to 4 MiB by default), and that prefix is put back in front of the
     * rest.
     */
    private Body classify(InputStream data) {
        long threshold = config.syrupDedicatedThresholdBytes();
        if (threshold <= 0) {
            return new Body(data, false);
        }
        try {
            if (data instanceof ByteArrayInputStream) {
                return new Body(data, data.available() > threshold);
            }
            if (threshold >= Integer.MAX_VALUE - 16) {
                return new Body(data, false); // too large to probe by buffering
            }
            byte[] head = data.readNBytes((int) threshold + 1);
            if (head.length <= threshold) {
                return new Body(new ByteArrayInputStream(head), false);
            }
            return new Body(new java.io.SequenceInputStream(new ByteArrayInputStream(head), data),
                    true);
        } catch (java.io.IOException e) {
            throw new me.predatorray.candybox.common.exception.StorageException(
                    "Failed reading Candy content stream", e);
        }
    }

    /**
     * Appends all of {@code data} to {@code write} one chunk at a time, outside the write lock.
     * The write is aborted if reading or writing fails, or the size limit is exceeded.
     */
    private void writeStaged(StagedWrite write, InputStream data) {
        byte[] buf = new byte[config.sizeLimits().chunkSizeBytes()];
        try {
            int n;
            while ((n = data.readNBytes(buf, 0, buf.length)) > 0) {
                appendStaged(write, buf, 0, n);
            }
        } catch (java.io.IOException e) {
            abortStaged(write);
            throw new me.predatorray.candybox.common.exception.StorageException(
                    "Failed reading Candy content stream", e);
        } catch (RuntimeException e) {
            abortStaged(write);
            throw e;
        }
    }

    /** Convenience byte[] put. */
    public CandyMetadata putCandy(CandyKey key, byte[] data, String contentType,
                                  Map<String, String> userMetadata, String idempotencyToken) {
        return putCandy(key, new ByteArrayInputStream(data), contentType, userMetadata, idempotencyToken);
    }

    // ---- multipart upload -------------------------------------------------------------------

    /**
     * Begins a multipart upload targeting {@code key}. Records an in-flight upload in the manifest
     * (fenced) so it survives owner handover, and returns the {@code uploadId} the client uses for
     * subsequent {@link #uploadPart} / {@link #completeMultipartUpload} / {@link #abortMultipartUpload}
     * calls. The {@code uploadId} is a 128-bit random base32 string generated by the engine.
     */
    public String createMultipartUpload(CandyKey key, String contentType,
                                        Map<String, String> userMetadata) {
        return createMultipartUpload(key, contentType, userMetadata, ObjectHeaders.EMPTY);
    }

    /**
     * {@link #createMultipartUpload(CandyKey, String, Map)} also recording the standard object
     * headers the completed object is stored with. An upload with headers is recorded in a
     * manifest v9 edit; one without keeps v8.
     */
    public String createMultipartUpload(CandyKey key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers) {
        return createMultipartUpload(key, contentType, userMetadata, headers, ObjectTags.EMPTY);
    }

    /**
     * {@link #createMultipartUpload(CandyKey, String, Map, ObjectHeaders)} also recording the tag
     * set the completed object is stored with ({@code x-amz-tagging}). An upload with tags is
     * recorded in a manifest v10 edit.
     */
    public String createMultipartUpload(CandyKey key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers,
                                        ObjectTags tags) {
        Validation.checkCandyKey(key, config.sizeLimits());
        Validation.checkUserMetadata(userMetadata, config.sizeLimits());
        ObjectHeaders objectHeaders = ObjectHeaders.orEmpty(headers);
        objectHeaders.validate();
        ObjectTags objectTags = ObjectTags.orEmpty(tags);
        objectTags.validate();
        Map<String, String> metadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
        lock.writeLock().lock();
        try {
            int inFlight = manifest.current().multipartUploads().size();
            if (inFlight >= config.multipartMaxConcurrentUploadsPerBox()) {
                throw new ValidationException("Too many in-flight multipart uploads in box "
                        + box + " (cap=" + config.multipartMaxConcurrentUploadsPerBox() + ")");
            }
            String uploadId = generateUploadId();
            MultipartUploadState upload = new MultipartUploadState(uploadId, key.value(), contentType,
                    metadata, objectHeaders, objectTags, clock.currentTimeMillis(),
                    java.util.Map.of());
            manifest.apply(ManifestEdit.builder().addUpload(upload).build());
            return uploadId;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Streams a part's bytes into Syrups, then records the resulting {@link Part} in the manifest
     * under {@code (uploadId, partNumber)}. A re-upload of the same {@code partNumber} supersedes the
     * prior part (last-write-wins); its Syrup segments are enqueued as pending orphans for GC.
     *
     * @return the per-part CRC32C and length, useful to the gateway for ETag construction
     */
    public PartUploadResult uploadPart(String uploadId, int partNumber, InputStream data) {
        if (uploadId == null || uploadId.isEmpty()) {
            throw new ValidationException("uploadId is required");
        }
        if (partNumber < 1 || partNumber > config.multipartMaxParts()) {
            throw new ValidationException("partNumber must be in [1, " + config.multipartMaxParts()
                    + "]");
        }
        Body body = classify(data);
        if (body.dedicated()) {
            // Like a large PUT: write the bytes outside the lock, then commit the part upsert.
            lock.readLock().lock();
            try {
                checkNotClosed();
                rejectIfStalled();
                if (!manifest.current().multipartUploads().containsKey(uploadId)) {
                    throw new CandyNotFoundException(box.value(), uploadId);
                }
            } finally {
                lock.readLock().unlock();
            }
            StagedWrite write = beginStagedWrite();
            writeStaged(write, body.in());
            return commitStagedPart(write, uploadId, partNumber);
        }
        data = body.in();
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            MultipartUploadState upload = manifest.current().multipartUploads().get(uploadId);
            if (upload == null) {
                throw new CandyNotFoundException(box.value(), uploadId);
            }
            // The bytes go to Syrups via the normal write path, exactly like a single PUT.
            SyrupWriteResult written = syrupManager.writeCandy(data);
            Validation.checkCandySize(written.contentLength(), config.sizeLimits());
            Part newPart = new Part(written.contentLength(), config.sizeLimits().chunkSizeBytes(),
                    written.crc32c(), written.segments(), written.md5Hex());
            // Apply the manifest edit; on success the old part (if any) becomes a pending orphan.
            Part previous = upload.parts().get(partNumber);
            manifest.apply(ManifestEdit.builder()
                    .addPartUpsert(uploadId, partNumber, newPart)
                    .addedSyrups(syrupIds(newPart))
                    .build());
            recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
            // Defensive: if we just superseded a part, its segments are reachable only through the
            // pending-orphan path now.
            if (previous != null) {
                // referenced-syrup recompute already enqueued any newly-orphaned ledger.
                LOG.debug("Superseded part {} of upload {} ({} bytes)", partNumber, uploadId,
                        previous.partLength());
            }
            return new PartUploadResult(written.crc32c(), written.contentLength(), written.md5Hex());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** A part's Syrups join the live set, so they become orphans once nothing references them. */
    private static Set<Long> syrupIds(Part part) {
        Set<Long> ids = new LinkedHashSet<>();
        for (SegmentRef seg : part.segments()) {
            ids.add(seg.syrupId());
        }
        return ids;
    }

    /** Convenience: byte[] form of {@link #uploadPart}. */
    public PartUploadResult uploadPart(String uploadId, int partNumber, byte[] data) {
        return uploadPart(uploadId, partNumber, new ByteArrayInputStream(data));
    }

    // ---- staged (streamed) writes -----------------------------------------------------------

    /**
     * Opens a staged write: a Candy or part whose bytes arrive over several
     * {@link #appendStaged} calls, so no single request has to carry (or buffer) all of them.
     * Appends write the write's own Syrups without taking the partition write lock; nothing is
     * visible until a commit. See {@link StagedWrite}.
     */
    public StagedWrite beginStagedWrite() {
        lock.writeLock().lock();
        try {
            checkNotClosed();
            StagedWrite write = new StagedWrite(this, syrupManager.newStagedStream());
            openStaged.add(write);
            return write;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Writes {@code len} more bytes of a staged write into Syrups. Whole chunks are written now; a
     * remainder shorter than a chunk waits in memory for the next append or the commit. A write
     * that would exceed the size limit, or whose Syrup append fails, is aborted.
     *
     * <p>Runs outside the partition write lock: the write's Syrups are its own and stay pinned
     * through {@link #openStaged} while it is open, so neither the flush nor GC needs to wait for
     * these appends. Calls for one write must not overlap (a caller serializes them).
     */
    public void appendStaged(StagedWrite write, byte[] data, int off, int len) {
        checkStaged(write);
        if (!config.sizeLimits().isCandySizeAllowed(write.stream.length() + len)) {
            abortStaged(write);
            Validation.checkCandySize(write.stream.length() + len, config.sizeLimits());
        }
        try {
            syrupManager.append(write.stream, data, off, len);
        } catch (RuntimeException failure) {
            RuntimeException cause = stagedFailure(write, failure);
            abortStaged(write);
            throw cause;
        }
    }

    /**
     * Writes a staged write's last chunk and closes its Syrup, outside the write lock, ahead of a
     * commit. Aborts the write if that fails.
     */
    private SyrupWriteResult finishStaged(StagedWrite write) {
        try {
            checkStaged(write);
            return syrupManager.finish(write.stream);
        } catch (RuntimeException failure) {
            RuntimeException cause = stagedFailure(write, failure);
            abortStaged(write);
            throw cause;
        }
    }

    /**
     * The exception to report for a staged call that failed: a write closed by an engine close
     * (an ownership change) or by a concurrent abort fails the way a call made afterwards would.
     */
    private RuntimeException stagedFailure(StagedWrite write, RuntimeException failure) {
        if (closed) {
            return new NotOwnerException("Box " + box + " engine is closed");
        }
        if (write.isDone()) {
            return new ValidationException("The staged write is already committed or aborted");
        }
        return failure;
    }

    /**
     * Publishes a staged write as the Candy at {@code key}, exactly like
     * {@link #putCandy(CandyKey, InputStream, String, Map, String, ObjectAcl, CandyPrecondition)}
     * with the staged bytes: the precondition is evaluated and the HLC stamped under the write lock,
     * then the locator goes to the WAL and the memtable. The write is closed whatever the outcome.
     *
     * @throws PreconditionFailedException if the precondition does not hold (nothing is published)
     */
    public CandyMetadata commitStagedPut(StagedWrite write, CandyKey key, String contentType,
                                         Map<String, String> userMetadata, String idempotencyToken,
                                         ObjectAcl acl, CandyPrecondition precondition) {
        return commitStagedPut(write, key, contentType, userMetadata, ObjectHeaders.EMPTY,
                idempotencyToken, acl, precondition);
    }

    /** {@link #commitStagedPut} also storing the standard object {@code headers}. */
    public CandyMetadata commitStagedPut(StagedWrite write, CandyKey key, String contentType,
                                         Map<String, String> userMetadata, ObjectHeaders headers,
                                         String idempotencyToken, ObjectAcl acl,
                                         CandyPrecondition precondition) {
        return commitStagedPut(write, key, contentType, userMetadata, headers, ObjectTags.EMPTY,
                idempotencyToken, acl, precondition);
    }

    /** {@link #commitStagedPut} also storing the object headers and the tag set ({@code tags}). */
    public CandyMetadata commitStagedPut(StagedWrite write, CandyKey key, String contentType,
                                         Map<String, String> userMetadata, ObjectHeaders headers,
                                         ObjectTags tags, String idempotencyToken, ObjectAcl acl,
                                         CandyPrecondition precondition) {
        CandyPrecondition condition = CandyPrecondition.orNone(precondition);
        Map<String, String> metadata;
        ObjectHeaders objectHeaders = ObjectHeaders.orEmpty(headers);
        ObjectTags objectTags = ObjectTags.orEmpty(tags);
        try {
            Validation.checkCandyKey(key, config.sizeLimits());
            Validation.checkUserMetadata(userMetadata, config.sizeLimits());
            objectHeaders.validate();
            objectTags.validate();
            metadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
        } catch (RuntimeException invalid) {
            abortStaged(write);
            throw invalid;
        }
        SyrupWriteResult written = finishStaged(write);
        lock.writeLock().lock();
        try {
            checkStaged(write);
            CandyMetadata replay = idempotentResult(idempotencyToken);
            if (replay != null) {
                return replay;
            }
            rejectIfStalled();
            checkPreconditionLocked(key, condition);
            Validation.checkCandySize(written.contentLength(), config.sizeLimits());

            Hlc stamp = hlc.tick();
            CandyLocator locator = CandyLocator.singlePart(stamp, written.contentLength(),
                    config.sizeLimits().chunkSizeBytes(), contentType, metadata, written.crc32c(),
                    clock.currentTimeMillis(), written.segments(), acl,
                    ObjectEtag.singlePart(ObjectEtag.fromHex(written.md5Hex())), objectHeaders,
                    objectTags);
            Mutation mutation = new Mutation(key, locator);
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();

            CandyMetadata result = CandyMetadata.from(locator);
            if (idempotencyToken != null) {
                idempotencyCache.put(idempotencyToken, result);
            }
            putCount.incrementAndGet();
            return result;
        } finally {
            abortStagedLocked(write);
            lock.writeLock().unlock();
        }
    }

    /**
     * Publishes a staged write as part {@code partNumber} of upload {@code uploadId}, exactly like
     * {@link #uploadPart(String, int, InputStream)} with the staged bytes. The write is closed
     * whatever the outcome.
     */
    public PartUploadResult commitStagedPart(StagedWrite write, String uploadId, int partNumber) {
        try {
            if (uploadId == null || uploadId.isEmpty()) {
                throw new ValidationException("uploadId is required");
            }
            if (partNumber < 1 || partNumber > config.multipartMaxParts()) {
                throw new ValidationException("partNumber must be in [1, "
                        + config.multipartMaxParts() + "]");
            }
        } catch (RuntimeException invalid) {
            abortStaged(write);
            throw invalid;
        }
        SyrupWriteResult written = finishStaged(write);
        lock.writeLock().lock();
        try {
            checkStaged(write);
            rejectIfStalled();
            if (!manifest.current().multipartUploads().containsKey(uploadId)) {
                throw new CandyNotFoundException(box.value(), uploadId);
            }
            Validation.checkCandySize(written.contentLength(), config.sizeLimits());
            Part newPart = new Part(written.contentLength(), config.sizeLimits().chunkSizeBytes(),
                    written.crc32c(), written.segments(), written.md5Hex());
            manifest.apply(ManifestEdit.builder()
                    .addPartUpsert(uploadId, partNumber, newPart)
                    .addedSyrups(syrupIds(newPart))
                    .build());
            abortStagedLocked(write);
            recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
            return new PartUploadResult(written.crc32c(), written.contentLength(), written.md5Hex());
        } finally {
            abortStagedLocked(write);
            lock.writeLock().unlock();
        }
    }

    /**
     * Abandons a staged write: its Syrups stop being pinned by it and follow the normal orphan
     * rules. Idempotent.
     */
    public void abortStaged(StagedWrite write) {
        lock.writeLock().lock();
        try {
            abortStagedLocked(write);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Open staged writes (for tests and metrics). */
    public int openStagedWrites() {
        lock.readLock().lock();
        try {
            return openStaged.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    private void abortStagedLocked(StagedWrite write) {
        write.markDone();
        if (openStaged.remove(write)) {
            syrupManager.release(write.stream); // a no-op once finished by a commit
            // No longer pinned by the open write: the next flush joins its Syrups to the live set,
            // where whatever the commit (if any) did not reference becomes an orphan for GC.
            unflushedSyrups.addAll(write.stream.syrupIds());
        }
    }

    private void checkStaged(StagedWrite write) {
        if (write.engine != this) {
            throw new ValidationException("The staged write belongs to another engine");
        }
        checkNotClosed();
        write.checkOpen();
    }

    private void checkNotClosed() {
        if (closed) {
            throw new NotOwnerException("Box " + box + " engine is closed");
        }
    }

    /**
     * Server-side copy of a byte range of a live Candy into a part slot of an in-flight upload —
     * the engine reads the source bytes through {@link SyrupReader#readRange} and writes them into
     * Syrups as a fresh part (i.e. not zero-copy on the byte stream itself; the optimization to share
     * Syrup segments when the range aligns to chunk boundaries is a future refinement). Same-Box
     * only, mirroring {@link #copyCandy}.
     */
    public PartUploadResult uploadPartCopy(String uploadId, int partNumber, CandyKey src,
                                           long firstByte, long lastByte) {
        return uploadPartCopy(uploadId, partNumber, src, firstByte, lastByte, acl -> { });
    }

    /** Checks the resolved source ACL before reading bytes or updating the upload. */
    public PartUploadResult uploadPartCopy(String uploadId, int partNumber, CandyKey src,
                                           long firstByte, long lastByte,
                                           Consumer<ObjectAcl> authorizeSource) {
        return uploadPartCopy(uploadId, partNumber, src, firstByte, lastByte, 0, authorizeSource);
    }

    /** Checks source size against the same locator used to copy, before resolving the byte range. */
    public PartUploadResult uploadPartCopy(String uploadId, int partNumber, CandyKey src,
                                           long firstByte, long lastByte, long minSourceBytesExclusive,
                                           Consumer<ObjectAcl> authorizeSource) {
        return uploadPartCopy(uploadId, partNumber, src, firstByte, lastByte,
                minSourceBytesExclusive, authorizeSource, CandyPrecondition.NONE);
    }

    /** Also checks a copy-source precondition against the source version that is read. */
    public PartUploadResult uploadPartCopy(String uploadId, int partNumber, CandyKey src,
                                           long firstByte, long lastByte, long minSourceBytesExclusive,
                                           Consumer<ObjectAcl> authorizeSource,
                                           CandyPrecondition sourcePrecondition) {
        CandyPrecondition srcCondition = CandyPrecondition.orNone(sourcePrecondition);
        checkSourceSizeConstraint(minSourceBytesExclusive);
        Validation.checkCandyKey(src, config.sizeLimits());
        if (uploadId == null || uploadId.isEmpty()) {
            throw new ValidationException("uploadId is required");
        }
        if (partNumber < 1 || partNumber > config.multipartMaxParts()) {
            throw new ValidationException("partNumber must be in [1, " + config.multipartMaxParts()
                    + "]");
        }
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            MultipartUploadState upload = manifest.current().multipartUploads().get(uploadId);
            if (upload == null) {
                throw new CandyNotFoundException(box.value(), uploadId);
            }
            CandyLocator source = resolveLiveLocked(src)
                    .orElseThrow(() -> new CandyNotFoundException(box.value(), src.value()));
            authorizeSource.accept(source.acl());
            srcCondition.check(source);
            long total = source.contentLength();
            checkSourceSize(total, minSourceBytesExclusive);
            long resolvedFirst = firstByte < 0 ? 0 : firstByte;
            long resolvedLast = lastByte < 0 ? total - 1 : Math.min(lastByte, total - 1);
            if (total == 0 || resolvedFirst >= total || resolvedLast < resolvedFirst) {
                throw new ValidationException("InvalidRange: copy-source-range " + firstByte + "-"
                        + lastByte + " not satisfiable (object length " + total + ")");
            }
            // v1: buffer the slice in memory, then write through the normal Syrup chunker. The slice
            // size is bounded by the same per-part cap that already applies to UploadPart, so this is
            // no worse than a regular UploadPart of the same bytes. A true zero-copy that shares
            // Syrup segments when the source range aligns to chunk boundaries is a future refinement.
            java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream(
                    (int) Math.min(resolvedLast - resolvedFirst + 1, Integer.MAX_VALUE));
            syrupReader.readRange(source.parts(), resolvedFirst, resolvedLast, buffer);
            SyrupWriteResult written = syrupManager.writeCandy(
                    new java.io.ByteArrayInputStream(buffer.toByteArray()));
            Validation.checkCandySize(written.contentLength(), config.sizeLimits());
            Part newPart = new Part(written.contentLength(), config.sizeLimits().chunkSizeBytes(),
                    written.crc32c(), written.segments(), written.md5Hex());
            manifest.apply(ManifestEdit.builder()
                    .addPartUpsert(uploadId, partNumber, newPart)
                    .addedSyrups(syrupIds(newPart))
                    .build());
            recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
            return new PartUploadResult(written.crc32c(), written.contentLength(), written.md5Hex());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Materializes a multipart upload as a single multi-part {@link CandyLocator} at the upload's
     * target key. {@code expectedParts} must enumerate every recorded part in ascending order,
     * matching the recorded CRC32C — this is the S3 {@code CompleteMultipartUpload} contract and the
     * server-side validation that the client saw what the server has. Every part except the last must
     * be at least {@link CandyboxConfig#multipartMinPartBytes()} bytes.
     *
     * <p>Atomically (under the write lock): builds the assembled locator, appends the mutation to the
     * WAL, drops the upload from the manifest, and applies to the memtable. Fencing-gated.
     *
     * @return metadata for the materialized Candy, identical to a single-PUT response shape
     */
    public CandyMetadata completeMultipartUpload(String uploadId, java.util.List<PartCompletion> expectedParts,
                                                 String idempotencyToken) {
        return completeMultipartUpload(uploadId, expectedParts, idempotencyToken, ObjectAcl.NONE);
    }

    /** {@link #completeMultipartUpload(String, java.util.List, String)} stamping owner/grants. */
    public CandyMetadata completeMultipartUpload(String uploadId, java.util.List<PartCompletion> expectedParts,
                                                 String idempotencyToken, ObjectAcl acl) {
        return completeMultipartUpload(uploadId, expectedParts, idempotencyToken, acl,
                CandyPrecondition.NONE);
    }

    /**
     * Conditional completion: {@code precondition} is evaluated against the target key's live
     * version under the write lock, just before the assembled object is committed. On failure
     * nothing is written and the upload stays in progress.
     */
    public CandyMetadata completeMultipartUpload(String uploadId, java.util.List<PartCompletion> expectedParts,
                                                 String idempotencyToken, ObjectAcl acl,
                                                 CandyPrecondition precondition) {
        CandyPrecondition condition = CandyPrecondition.orNone(precondition);
        if (uploadId == null || uploadId.isEmpty()) {
            throw new ValidationException("uploadId is required");
        }
        if (expectedParts == null || expectedParts.isEmpty()) {
            throw new ValidationException("CompleteMultipartUpload requires at least one part");
        }
        CandyMetadata cached = idempotentResult(idempotencyToken);
        if (cached != null) {
            return cached;
        }
        lock.writeLock().lock();
        try {
            CandyMetadata replay = idempotentResult(idempotencyToken);
            if (replay != null) {
                return replay;
            }
            rejectIfStalled();
            MultipartUploadState upload = manifest.current().multipartUploads().get(uploadId);
            if (upload == null) {
                throw new CandyNotFoundException(box.value(), uploadId);
            }
            java.util.List<Part> ordered = new java.util.ArrayList<>(expectedParts.size());
            int lastPartNumber = 0;
            for (int i = 0; i < expectedParts.size(); i++) {
                PartCompletion completion = expectedParts.get(i);
                if (completion.partNumber() <= lastPartNumber) {
                    throw new ValidationException("Parts must be in strictly ascending partNumber order");
                }
                lastPartNumber = completion.partNumber();
                Part recorded = upload.parts().get(completion.partNumber());
                if (recorded == null) {
                    throw new ValidationException("Unknown part " + completion.partNumber()
                            + " in upload " + uploadId);
                }
                if (!completion.matches(recorded)) {
                    throw new ValidationException("Part " + completion.partNumber()
                            + " ETag does not match the recorded part");
                }
                if (completion.checksumCrc32c() != null
                        && completion.checksumCrc32c() != recorded.crc32c()) {
                    // Checked here, under the lock, against the very part being assembled.
                    throw new ValidationException("InvalidPart: the ChecksumCRC32C of part "
                            + completion.partNumber() + " does not match the uploaded part");
                }
                boolean isLast = i == expectedParts.size() - 1;
                if (!isLast && recorded.partLength() < config.multipartMinPartBytes()) {
                    throw new ValidationException("Part " + completion.partNumber()
                            + " is below the multipart minimum (" + config.multipartMinPartBytes()
                            + " bytes)");
                }
                ordered.add(recorded);
            }
            CandyKey targetKey = CandyKey.of(upload.key());
            checkPreconditionLocked(targetKey, condition);
            Hlc stamp = hlc.tick();
            CandyLocator locator = new CandyLocator(stamp, LocatorType.PUT, upload.contentType(),
                    upload.userMetadata(), clock.currentTimeMillis(), ordered, acl,
                    multipartEtag(ordered), upload.headers(), upload.tags());
            Mutation mutation = new Mutation(targetKey, locator);
            // Validate that the assembled locator stays within the configured cap before we write
            // anything irrevocable. (Re-serialized by SSTableWriter later anyway.)
            me.predatorray.candybox.common.serial.CandyLocatorSerializer.serialize(locator,
                    config.sizeLimits().maxLocatorBytes());

            wal.append(mutation);
            manifest.apply(ManifestEdit.builder().removedUploads(Set.of(uploadId)).build());
            active.put(mutation);
            maybeFlushLocked();

            CandyMetadata result = CandyMetadata.from(locator);
            if (idempotencyToken != null) {
                idempotencyCache.put(idempotencyToken, result);
            }
            putCount.incrementAndGet();
            return result;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Aborts a multipart upload: drops the entry from the manifest (fenced). Each of the upload's
     * recorded parts' Syrup segments now becomes orphan-reclaimable through the usual path.
     *
     * <p>Idempotent: aborting a non-existent {@code uploadId} is a no-op (matches S3 behavior of
     * returning 204 even for a missing upload).
     */
    public void abortMultipartUpload(String uploadId) {
        if (uploadId == null || uploadId.isEmpty()) {
            throw new ValidationException("uploadId is required");
        }
        lock.writeLock().lock();
        try {
            if (!manifest.current().multipartUploads().containsKey(uploadId)) {
                return;
            }
            manifest.apply(ManifestEdit.builder().removedUploads(Set.of(uploadId)).build());
            recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Snapshot of an in-flight multipart upload, or {@code null} if none. Returns a defensive copy so
     * callers can iterate freely.
     */
    public MultipartUploadState multipartUpload(String uploadId) {
        return manifest.current().multipartUploads().get(uploadId);
    }

    /** Snapshot of every in-flight multipart upload in the Box, in insertion order. */
    public java.util.List<MultipartUploadState> listMultipartUploads() {
        return new java.util.ArrayList<>(manifest.current().multipartUploads().values());
    }

    /**
     * The AWS multipart ETag ({@code MD5(part MD5s)-N}) of a completed upload, or {@code null} when a
     * part has no recorded MD5 (it was uploaded by a node that predates stored ETags), in which case
     * the object keeps the CRC32C-derived ETag.
     */
    private static ObjectEtag multipartEtag(java.util.List<Part> parts) {
        java.util.List<String> md5s = new java.util.ArrayList<>(parts.size());
        for (Part p : parts) {
            if (p.md5Hex() == null) {
                return null;
            }
            md5s.add(p.md5Hex());
        }
        return ObjectEtag.multipart(md5s);
    }

    /**
     * Per-part result of an {@link #uploadPart} call: the CRC32C and MD5 the gateway echoes back as
     * the part ETag, and the exact byte count the server received.
     *
     * @param md5Hex the part's MD5 (lowercase hex); {@code null} only for results built by older code
     */
    public record PartUploadResult(int crc32c, long partLength, String md5Hex) {

        /** A result without an MD5. */
        public PartUploadResult(int crc32c, long partLength) {
            this(crc32c, partLength, null);
        }
    }

    /**
     * One element of the client-supplied {@code CompleteMultipartUpload} part list — the part number
     * plus the part ETag the client got from the matching {@link #uploadPart} call, as the CRC32C
     * and/or MD5 it encodes. The server checks it against its recorded {@link Part}.
     *
     * @param crc32c the CRC32C the client believes the part has (the low 32 bits of a CRC-form ETag)
     * @param md5Hex the 32 hex digits of the client's part ETag, or {@code null} when the caller only
     *               knows the CRC32C (an older client)
     * @param checksumCrc32c the part's CRC32C as the client states it separately (S3
     *               {@code <ChecksumCRC32C>}), checked against the recorded part; {@code null} if
     *               none was given
     */
    public record PartCompletion(int partNumber, int crc32c, String md5Hex, Integer checksumCrc32c) {

        /** A completion that only carries the CRC32C. */
        public PartCompletion(int partNumber, int crc32c) {
            this(partNumber, crc32c, null);
        }

        /** A completion without a separately stated checksum. */
        public PartCompletion(int partNumber, int crc32c, String md5Hex) {
            this(partNumber, crc32c, md5Hex, null);
        }

        public PartCompletion {
            md5Hex = md5Hex == null ? null : ObjectEtag.normalizeMd5Hex(md5Hex);
        }

        /**
         * Whether this completion names {@code recorded}. A part with a recorded MD5 matches its MD5
         * ETag. During a rolling upgrade a client may still hold a CRC-form part ETag (24 zero hex
         * digits, then the CRC32C) from an older gateway, so a matching CRC32C in that form is also
         * accepted, as is a bare CRC32C from an older client. A part recorded without an MD5 can only
         * be matched by its CRC32C.
         */
        boolean matches(Part recorded) {
            if (recorded.md5Hex() != null && recorded.md5Hex().equals(md5Hex)) {
                return true;
            }
            boolean crcForm = md5Hex == null || md5Hex.startsWith("000000000000000000000000");
            return crcForm && recorded.crc32c() == crc32c;
        }
    }

    private static String generateUploadId() {
        byte[] raw = new byte[16];
        new java.security.SecureRandom().nextBytes(raw);
        // Base32 (Crockford-ish, no padding) without depending on java.util.Base64's URL-safety quirks.
        char[] alphabet = "0123456789abcdefghjkmnpqrstvwxyz".toCharArray();
        StringBuilder sb = new StringBuilder(26);
        long high = ((long) (raw[0] & 0xFF) << 56) | ((long) (raw[1] & 0xFF) << 48)
                | ((long) (raw[2] & 0xFF) << 40) | ((long) (raw[3] & 0xFF) << 32)
                | ((long) (raw[4] & 0xFF) << 24) | ((long) (raw[5] & 0xFF) << 16)
                | ((long) (raw[6] & 0xFF) << 8) | (raw[7] & 0xFF);
        long low = ((long) (raw[8] & 0xFF) << 56) | ((long) (raw[9] & 0xFF) << 48)
                | ((long) (raw[10] & 0xFF) << 40) | ((long) (raw[11] & 0xFF) << 32)
                | ((long) (raw[12] & 0xFF) << 24) | ((long) (raw[13] & 0xFF) << 16)
                | ((long) (raw[14] & 0xFF) << 8) | (raw[15] & 0xFF);
        for (int i = 0; i < 13; i++) {
            sb.append(alphabet[(int) ((high >>> (60 - i * 5)) & 0x1F)]);
        }
        for (int i = 0; i < 13; i++) {
            sb.append(alphabet[(int) ((low >>> (60 - i * 5)) & 0x1F)]);
        }
        return sb.toString();
    }

    // ---- single-key writes ------------------------------------------------------------------

    /** Writes a DELETE tombstone for {@code key} under a fresh HLC. */
    public void deleteCandy(CandyKey key) {
        deleteCandy(key, CandyPrecondition.NONE);
    }

    /**
     * Conditional delete: {@code precondition} is evaluated against the live version under the
     * write lock, so a stale {@code If-Match} never removes a newer write.
     *
     * @throws PreconditionFailedException if the precondition does not hold (nothing is written)
     */
    public void deleteCandy(CandyKey key, CandyPrecondition precondition) {
        Validation.checkCandyKey(key, config.sizeLimits());
        CandyPrecondition condition = CandyPrecondition.orNone(precondition);
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            checkPreconditionLocked(key, condition);
            Hlc stamp = hlc.tick();
            Mutation mutation = new Mutation(key, CandyLocator.tombstone(stamp, clock.currentTimeMillis()));
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();
            deleteCount.incrementAndGet();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Server-side, zero-copy copy: writes a fresh PUT at {@code dst} that points at the <em>same</em>
     * Syrup segments as the live Candy at {@code src} — no Candy bytes are read or rewritten. Both keys
     * then resolve to identical content (and share the same whole-object CRC). Same-Box only.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code src}
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken) {
        return copyCandy(src, dst, idempotencyToken, ObjectAcl.NONE);
    }

    /**
     * {@link #copyCandy(CandyKey, CandyKey, String)} stamping the destination's owner/grants. Per
     * S3 CopyObject semantics the destination does <em>not</em> inherit the source's ACL — the
     * requester owns the copy (the caller passes that identity here).
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl) {
        return copyCandy(src, dst, idempotencyToken, dstAcl, acl -> { });
    }

    /** Checks the resolved source ACL under the write lock, before copying that version. */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl, Consumer<ObjectAcl> authorizeSource) {
        return copyCandy(src, dst, idempotencyToken, dstAcl, authorizeSource,
                CandyPrecondition.NONE, CandyPrecondition.NONE);
    }

    /**
     * Conditional copy: {@code sourcePrecondition} is evaluated against the source version that is
     * copied and {@code precondition} against the destination's live version, both under the
     * write lock that commits the copy.
     *
     * @throws PreconditionFailedException if either precondition does not hold (nothing is written)
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl, Consumer<ObjectAcl> authorizeSource,
                                   CandyPrecondition precondition,
                                   CandyPrecondition sourcePrecondition) {
        return copyCandy(src, dst, idempotencyToken, dstAcl, authorizeSource, precondition,
                sourcePrecondition, null, null);
    }

    /**
     * Copy whose destination takes {@code contentType}/{@code userMetadata} instead of the source's
     * (S3 {@code x-amz-metadata-directive: REPLACE}) when {@code userMetadata} is non-null; a null
     * {@code userMetadata} keeps the source's. Only a replacing copy may target its own source key:
     * it appends a new locator for the same key over the same parts, i.e. an in-place metadata
     * update. Preconditions are evaluated as in the conditional copy.
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl, Consumer<ObjectAcl> authorizeSource,
                                   CandyPrecondition precondition,
                                   CandyPrecondition sourcePrecondition,
                                   String contentType, Map<String, String> userMetadata) {
        return copyCandy(src, dst, idempotencyToken, dstAcl, authorizeSource, precondition,
                sourcePrecondition, contentType, userMetadata, ObjectHeaders.EMPTY);
    }

    /**
     * Copy as above whose replacement also carries the standard object headers: a replacing copy
     * ({@code userMetadata} non-null) stores {@code headers} (none when null) instead of the
     * source's, and a plain copy keeps the source's headers whatever {@code headers} is.
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl, Consumer<ObjectAcl> authorizeSource,
                                   CandyPrecondition precondition,
                                   CandyPrecondition sourcePrecondition,
                                   String contentType, Map<String, String> userMetadata,
                                   ObjectHeaders headers) {
        return copyCandy(src, dst, idempotencyToken, dstAcl, authorizeSource, precondition,
                sourcePrecondition, contentType, userMetadata, headers, null);
    }

    /**
     * Copy as above that also replaces the source's tag set with {@code tags} when non-null (S3
     * {@code x-amz-tagging-directive: REPLACE}, independent of the metadata directive); a null
     * {@code tags} keeps the source's tags.
     */
    public CandyMetadata copyCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                   ObjectAcl dstAcl, Consumer<ObjectAcl> authorizeSource,
                                   CandyPrecondition precondition,
                                   CandyPrecondition sourcePrecondition,
                                   String contentType, Map<String, String> userMetadata,
                                   ObjectHeaders headers, ObjectTags tags) {
        ObjectHeaders newHeaders = null;
        if (userMetadata != null) {
            Validation.checkUserMetadata(userMetadata, config.sizeLimits());
            newHeaders = ObjectHeaders.orEmpty(headers);
            newHeaders.validate();
        }
        if (tags != null) {
            tags.validate();
        }
        return copyOrRename(src, dst, idempotencyToken, false, dstAcl, authorizeSource,
                CandyPrecondition.orNone(precondition), CandyPrecondition.orNone(sourcePrecondition),
                contentType, userMetadata == null ? null : Map.copyOf(userMetadata), newHeaders,
                tags);
    }

    /**
     * Server-side, zero-copy rename/move: like {@link #copyCandy} but also writes a DELETE tombstone at
     * {@code src}, atomically (one WAL batch is durable before either memtable mutation is applied
     * under the write lock). The Candy's bytes never move; only locator pointers are rewritten.
     * Same-Box only.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code src}
     */
    public CandyMetadata renameCandy(CandyKey src, CandyKey dst, String idempotencyToken) {
        return renameCandy(src, dst, idempotencyToken, acl -> { });
    }

    /** Checks the resolved source ACL under the write lock, before moving that version. */
    public CandyMetadata renameCandy(CandyKey src, CandyKey dst, String idempotencyToken,
                                     Consumer<ObjectAcl> authorizeSource) {
        // A rename is a move: the object keeps its identity, so owner + grants travel with it.
        return copyOrRename(src, dst, idempotencyToken, true, null, authorizeSource,
                CandyPrecondition.NONE, CandyPrecondition.NONE, null, null, null, null);
    }

    /**
     * {@code dstAcl == null} ⇒ keep the source's owner/grants (rename); else stamp it (copy).
     * {@code newMetadata == null} ⇒ keep the source's content type, user metadata and object
     * headers; else take {@code newContentType}, {@code newMetadata} and {@code newHeaders}.
     * {@code newTags == null} ⇒ keep the source's tag set; else store {@code newTags}.
     */
    private CandyMetadata copyOrRename(CandyKey src, CandyKey dst, String idempotencyToken,
                                       boolean tombstoneSource, ObjectAcl dstAcl,
                                       Consumer<ObjectAcl> authorizeSource,
                                       CandyPrecondition dstCondition,
                                       CandyPrecondition srcCondition,
                                       String newContentType, Map<String, String> newMetadata,
                                       ObjectHeaders newHeaders, ObjectTags newTags) {
        Validation.checkCandyKey(src, config.sizeLimits());
        Validation.checkCandyKey(dst, config.sizeLimits());
        // A self-copy is meaningful only as a metadata replacement (an in-place update).
        if (src.equals(dst) && (tombstoneSource || newMetadata == null)) {
            throw new ValidationException("source and destination keys must differ");
        }
        CandyMetadata cached = idempotentResult(idempotencyToken);
        if (cached != null) {
            return cached;
        }
        lock.writeLock().lock();
        try {
            CandyMetadata replay = idempotentResult(idempotencyToken);
            if (replay != null) {
                return replay;
            }
            rejectIfStalled();
            CandyLocator source = resolveLiveLocked(src)
                    .orElseThrow(() -> new CandyNotFoundException(box.value(), src.value()));
            authorizeSource.accept(source.acl());
            srcCondition.check(source);
            checkPreconditionLocked(dst, dstCondition);

            // The destination locator reuses the source's parts verbatim — zero copy of the bytes
            // *and* zero rebuild of the part list, so a multipart source becomes a multipart-shaped
            // copy with identical Syrup references.
            Hlc stamp = hlc.tick();
            // The bytes are identical, so the copy keeps the source's stored ETag and unknown
            // locator extensions even when it replaces the metadata (AWS gives a copy of a
            // multipart object a fresh single-part MD5; Candybox does not reread the bytes). The
            // object headers are metadata: a replacing copy takes the request's.
            CandyLocator dstLocator = new CandyLocator(stamp, LocatorType.PUT,
                    newMetadata == null ? source.contentType() : newContentType,
                    newMetadata == null ? source.userMetadata() : newMetadata,
                    clock.currentTimeMillis(), source.parts(),
                    dstAcl == null ? source.acl() : dstAcl, source.etag(),
                    newMetadata == null ? source.headers() : ObjectHeaders.orEmpty(newHeaders),
                    newTags == null ? source.tags() : newTags, source.extensions());
            Mutation dstMutation = new Mutation(dst, dstLocator);
            // Reject oversized locators and serialize the complete batch before any append.
            me.predatorray.candybox.common.serial.CandyLocatorSerializer.serialize(dstLocator,
                    config.sizeLimits().maxLocatorBytes());

            Mutation tombstone = null;
            if (tombstoneSource) {
                tombstone = new Mutation(src,
                        CandyLocator.tombstone(hlc.tick(), clock.currentTimeMillis()));
                wal.append(WalEntry.batch(List.of(dstMutation, tombstone)));
            } else {
                wal.append(dstMutation);
            }
            // Apply only after the whole record is durable. Ambiguous failures are recovered;
            // never compensate by deleting dst, since the batch may already be committed.
            active.put(dstMutation);
            if (tombstone != null) {
                active.put(tombstone);
                deleteCount.incrementAndGet();
            }
            maybeFlushLocked();

            CandyMetadata result = CandyMetadata.from(dstLocator);
            if (idempotencyToken != null) {
                idempotencyCache.put(idempotencyToken, result);
            }
            putCount.incrementAndGet();
            return result;
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ---- cross-partition zero-copy (copy/rename across partitions) ---------------------------

    /**
     * Resolves a key to its live {@link CandyLocator}, for a cross-partition copy/rename: the client
     * relays the returned parts to the destination partition's owner (which has no way to read this
     * partition's manifest directly), where {@link #zeroCopyPut} reuses the segments verbatim.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code key}
     */
    public CandyLocator resolveLocator(CandyKey key) {
        Validation.checkCandyKey(key, config.sizeLimits());
        return resolveLive(key)
                .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
    }

    /**
     * {@link #resolveLocator(CandyKey)} that also checks a copy-source precondition against the
     * resolved version, the one a cross-partition copy relays.
     */
    public CandyLocator resolveLocator(CandyKey key, Consumer<ObjectAcl> authorizeSource,
                                       CandyPrecondition sourcePrecondition) {
        CandyLocator locator = resolveLocator(key);
        authorizeSource.accept(locator.acl());
        CandyPrecondition.orNone(sourcePrecondition).check(locator);
        return locator;
    }

    /** Pending destination decisions to publish or clean after source acknowledgement. */
    public List<RenameReceipt> listRenameReceipts() {
        lock.readLock().lock();
        try { return List.copyOf(renameReceipts.values()); }
        finally { lock.readLock().unlock(); }
    }

    /** Forget an acknowledged receipt without allowing its old WAL entry to resurrect it. */
    public void clearRenameReceipt(String token) {
        lock.writeLock().lock();
        try {
            // Rotate away the commit record before recording its removal: replay must not resurrect it.
            flushLocked();
            manifest.apply(ManifestEdit.builder().removedRenameReceipts(Set.of(token)).build());
            renameReceipts.remove(token);
        } finally { lock.writeLock().unlock(); }
    }

    /** Commit the destination PUT and its recovery receipt in one ledger entry. */
    public CandyMetadata zeroCopyRename(CandyKey dst, CandyLocator source, String token,
            String incarnation, String relayToken, int srcPartition, String srcKey) {
        return zeroCopyRename(dst, source, token, incarnation, relayToken, srcPartition, srcKey, () -> { });
    }

    /** Revalidate the transfer under the engine lock before a new commit; retries of a receipt reuse it. */
    public CandyMetadata zeroCopyRename(CandyKey dst, CandyLocator source, String token,
            String incarnation, String relayToken, int srcPartition, String srcKey, Runnable beforeCommit) {
        return zeroCopyPut(dst, source.parts(), source.contentType(), source.userMetadata(), 0,
                source.acl(), source.etag(), source.headers(), source.tags(), source.extensions(),
                null,
                result -> new RenameReceipt(token, incarnation, relayToken,
                        srcPartition, srcKey, source.hlc(), dst.value(), result), token, beforeCommit,
                CandyPrecondition.NONE);
    }

    /**
     * Writes a fresh PUT at {@code dst} that reuses {@code parts} verbatim — the zero-copy trick, but
     * across partitions: the {@code parts} were resolved from a source Candy in <em>another</em>
     * partition (via {@link #resolveLocator} relayed by the client). No Candy bytes are read or
     * rewritten; the destination locator points at the very same Syrup segments, which stay alive
     * Box-globally because every partition publishes its held-Syrup set (see the server's
     * Box-global GC). Same-Box only.
     */
    public CandyMetadata zeroCopyPut(CandyKey dst, List<Part> parts, String contentType,
                                     Map<String, String> userMetadata, long createdAtMillis,
                                     ObjectAcl acl, String idempotencyToken) {
        return zeroCopyPut(dst, parts, contentType, userMetadata, createdAtMillis, acl, null,
                ObjectHeaders.EMPTY, ObjectTags.EMPTY, List.of(), idempotencyToken,
                CandyPrecondition.NONE);
    }

    /**
     * Conditional {@link #zeroCopyPut(CandyKey, List, String, Map, long, ObjectAcl, String)}: the
     * destination precondition of a cross-partition copy, evaluated on the destination owner under
     * the write lock that commits the copy.
     */
    public CandyMetadata zeroCopyPut(CandyKey dst, List<Part> parts, String contentType,
                                     Map<String, String> userMetadata, long createdAtMillis,
                                     ObjectAcl acl, String idempotencyToken,
                                     CandyPrecondition precondition) {
        return zeroCopyPut(dst, parts, contentType, userMetadata, createdAtMillis, acl, null,
                ObjectHeaders.EMPTY, ObjectTags.EMPTY, List.of(), idempotencyToken, precondition);
    }

    /**
     * {@link #zeroCopyPut(CandyKey, List, String, Map, long, ObjectAcl, String, CandyPrecondition)}
     * also keeping the source's stored ETag ({@code null} when the source has none) and its
     * preserved extension fields (the bytes are the same), and storing {@code headers} (the
     * source's on a plain copy, the request's on a replacing one) and {@code tags} (the source's
     * unless the copy replaces them).
     */
    public CandyMetadata zeroCopyPut(CandyKey dst, List<Part> parts, String contentType,
                                     Map<String, String> userMetadata, long createdAtMillis,
                                     ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers,
                                     ObjectTags tags, List<LocatorExtension> extensions,
                                     String idempotencyToken, CandyPrecondition precondition) {
        return zeroCopyPut(dst, parts, contentType, userMetadata, createdAtMillis, acl, etag,
                headers, tags, extensions, idempotencyToken, null, null, () -> { },
                CandyPrecondition.orNone(precondition));
    }

    private CandyMetadata zeroCopyPut(CandyKey dst, List<Part> parts, String contentType,
            Map<String, String> userMetadata, long createdAtMillis, ObjectAcl acl, ObjectEtag etag,
            ObjectHeaders headers, ObjectTags tags, List<LocatorExtension> extensions,
            String idempotencyToken,
            java.util.function.Function<CandyLocator, RenameReceipt> receiptFactory,
            String renameToken, Runnable beforeCommit, CandyPrecondition precondition) {
        Validation.checkCandyKey(dst, config.sizeLimits());
        Map<String, String> metadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
        ObjectHeaders objectHeaders = ObjectHeaders.orEmpty(headers);
        objectHeaders.validate();
        ObjectTags objectTags = ObjectTags.orEmpty(tags);
        objectTags.validate();
        CandyMetadata cached = idempotentResult(idempotencyToken);
        if (cached != null) {
            return cached;
        }
        lock.writeLock().lock();
        try {
            RenameReceipt prior = renameReceipts.get(renameToken);
            if (prior != null) {
                if (!prior.sameTransfer(receiptFactory.apply(prior.result()))) {
                    throw new ValidationException("Rename token belongs to a different transfer");
                }
                return CandyMetadata.from(prior.result());
            }
            CandyMetadata replay = idempotentResult(idempotencyToken);
            if (replay != null) {
                return replay;
            }
            rejectIfStalled();
            beforeCommit.run();
            checkPreconditionLocked(dst, precondition);
            Hlc stamp = hlc.tick();
            CandyLocator dstLocator = new CandyLocator(stamp, LocatorType.PUT, contentType, metadata,
                    createdAtMillis > 0 ? createdAtMillis : clock.currentTimeMillis(),
                    List.copyOf(parts), acl == null ? ObjectAcl.NONE : acl, etag, objectHeaders,
                    objectTags, extensions);
            Mutation mutation = new Mutation(dst, dstLocator);
            RenameReceipt receipt = receiptFactory == null ? null : receiptFactory.apply(dstLocator);
            if (receipt != null) {
                long bytes = receipt.serialize().length + 5L;
                for (RenameReceipt retained : renameReceipts.values()) { bytes += retained.serialize().length + 5L; }
                if (renameReceipts.size() >= MAX_RENAME_RECEIPTS || bytes > MAX_RENAME_RECEIPT_BYTES) {
                    throw new BusyException("Unacknowledged rename receipt budget exhausted");
                }
            }
            ledgerStore.retainLedgers(dstLocator.segments().stream()
                    .map(SegmentRef::syrupId).toList());
            wal.append(receipt == null ? WalEntry.of(mutation) : new WalEntry.RenamePut(mutation, receipt));
            if (receipt != null) { renameReceipts.put(receipt.token(), receipt); }
            active.put(mutation);
            // The parts may point at a Syrup this partition already counts as a pending orphan. Clear it
            // here so its grace period restarts: the next recompute may only run once this reference is
            // gone again and would keep the old stamp, and claim-time re-validation only guards safety.
            // Tracking it as unflushed holds it for siblings until the next flush stamps it, so a
            // reference that never reaches an SSTable still gets its own grace period.
            for (SegmentRef seg : dstLocator.segments()) {
                pendingOrphanSyrups.remove(seg.syrupId());
                unflushedSyrups.add(seg.syrupId());
            }
            maybeFlushLocked();
            CandyMetadata result = CandyMetadata.from(dstLocator);
            if (idempotencyToken != null) {
                idempotencyCache.put(idempotencyToken, result);
            }
            putCount.incrementAndGet();
            return result;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Conditionally tombstones {@code key} only if its live locator's HLC equals {@code expectedHlc}
     * — the LWW-safe source delete that finalizes a cross-partition rename. If the source was already
     * deleted, or legitimately re-{@code put} after the rename began (a strictly newer HLC), the
     * delete is a no-op so a delayed/duplicated finalize can never clobber a newer value.
     *
     * @return {@code true} if a tombstone was written, {@code false} if the condition did not hold
     */
    public boolean deleteCandyConditional(CandyKey key, Hlc expectedHlc) {
        Validation.checkCandyKey(key, config.sizeLimits());
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            CandyLocator live = resolveLiveLocked(key).orElse(null);
            if (live == null || expectedHlc == null || !live.hlc().equals(expectedHlc)) {
                return false;
            }
            Hlc stamp = hlc.tick();
            Mutation mutation = new Mutation(key, CandyLocator.tombstone(stamp,
                    clock.currentTimeMillis()));
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();
            deleteCount.incrementAndGet();
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Records a cross-partition {@link RenameIntent} this (source) partition owes a delete for. */
    public void recordRenameIntent(RenameIntent intent) {
        lock.writeLock().lock();
        try {
            manifest.apply(ManifestEdit.builder().addRenameIntent(intent).build());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Clears a recorded rename intent once it has been finalized or abandoned. */
    public void clearRenameIntent(String token) {
        lock.writeLock().lock();
        try {
            manifest.apply(ManifestEdit.builder()
                    .removedRenameIntents(java.util.Set.of(token)).build());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** The cross-partition rename intents this partition still owes a source delete for. */
    public List<RenameIntent> listRenameIntents() {
        return new java.util.ArrayList<>(manifest.current().renameIntents().values());
    }

    /**
     * The set of Syrup ids this partition currently references — manifest SSTable refs, in-flight
     * multipart parts, the memtable, and the open write Syrup.
     */
    public java.util.Set<Long> referencedSyrups() {
        lock.readLock().lock();
        try {
            return referencedSyrupsLocked();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * {@link #referencedSyrups()} plus the not yet stamped Syrups since the last flush and the pending
     * orphans first seen after {@code orphanedAfterMillis} (now minus the GC grace period). Published
     * to coordination as what a sibling's GC must keep: a sibling may have orphaned the same Syrup
     * long ago, and its own stamp says nothing about this partition's last reference.
     */
    public java.util.Set<Long> heldSyrups(long orphanedAfterMillis) {
        lock.readLock().lock();
        try {
            java.util.Set<Long> held = referencedSyrupsLocked();
            held.addAll(unflushedSyrups);
            pendingOrphanSyrups.forEach((syrup, since) -> {
                if (since > orphanedAfterMillis) {
                    held.add(syrup);
                }
            });
            return held;
        } finally {
            lock.readLock().unlock();
        }
    }

    private java.util.Set<Long> referencedSyrupsLocked() {
        ManifestState current = manifest.current();
        java.util.Set<Long> referenced = new java.util.HashSet<>(current.referencedSyrups());
        // In-flight multipart uploads pin their parts' Syrups until Complete or Abort fires.
        referenced.addAll(current.multipartReferencedSyrups());
        for (java.util.Iterator<Mutation> it = active.iterator(); it.hasNext(); ) {
            for (SegmentRef seg : it.next().locator().segments()) {
                referenced.add(seg.syrupId());
            }
        }
        long openSyrup = syrupManager.currentSyrupId();
        if (openSyrup >= 0) {
            referenced.add(openSyrup);
        }
        referenced.addAll(stagingSyrupsLocked());
        return referenced;
    }

    /**
     * The Syrups of staged writes: the idle lanes kept for the next one, then those of every open
     * write (in that order, so a lane moving from the pool to a write is seen at least once).
     * They are pinned like the open write Syrup, and every flush records them in the live set.
     */
    private java.util.Set<Long> stagingSyrupsLocked() {
        java.util.Set<Long> syrups = syrupManager.idleLaneSyrupIds();
        for (StagedWrite write : openStaged) {
            syrups.addAll(write.stream.syrupIds());
        }
        return syrups;
    }

    /**
     * Deletes every live Candy whose key falls in {@code [startInclusive, endExclusive)} with a single
     * O(1) range tombstone — no per-key scan or write. Either bound may be null (null start = from the
     * beginning of the keyspace, null end = to the end). Keys written later (with a higher HLC) are not
     * affected. The shadowed Candies' bytes are reclaimed lazily at compaction (DESIGN §8,§9).
     */
    public void deleteRange(CandyKey startInclusive, CandyKey endExclusive) {
        if (startInclusive != null) {
            Validation.checkCandyKey(startInclusive, config.sizeLimits());
        }
        if (endExclusive != null) {
            Validation.checkCandyKey(endExclusive, config.sizeLimits());
        }
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            RangeTombstone tombstone = new RangeTombstone(startInclusive, endExclusive, hlc.tick());
            wal.append(tombstone);
            active.delete(tombstone);
            maybeFlushLocked();
            deleteCount.incrementAndGet();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Deletes every live Candy whose key starts with {@code prefix} via a single range tombstone over
     * {@code [prefix, prefixSuccessor)}. An empty prefix deletes the whole Box.
     */
    public void deleteRangeByPrefix(String prefix) {
        if (prefix == null || prefix.isEmpty()) {
            deleteRange(null, null);
            return;
        }
        CandyKey start = CandyKey.of(prefix);
        byte[] successor = me.predatorray.candybox.common.util.Bytes.prefixSuccessor(start.utf8Bytes());
        deleteRange(start, successor == null ? null : CandyKey.ofUtf8(successor));
    }

    // ---- object ACLs -------------------------------------------------------------------------

    /**
     * The live Candy's owner + grants (possibly {@link ObjectAcl#NONE} for pre-auth objects).
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code key}
     */
    public ObjectAcl getCandyAcl(CandyKey key) {
        CandyLocator locator = resolveLive(key)
                .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
        return locator.acl();
    }

    /**
     * Replaces the live Candy's owner/grants with a metadata-only locator rewrite: the new locator
     * reuses the parts verbatim (the zero-copy trick), gets a fresh HLC, and goes through the normal
     * WAL + memtable path — so it is fenced, durable, and replayed on handover like any write. The
     * shadowed locator shares the same segments, so GC's reference counting is undisturbed.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code key}
     */
    public CandyMetadata setCandyAcl(CandyKey key, ObjectAcl acl) {
        Validation.checkCandyKey(key, config.sizeLimits());
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            CandyLocator current = resolveLiveLocked(key)
                    .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
            CandyLocator updated = current.withAcl(hlc.tick(), acl);
            Mutation mutation = new Mutation(key, updated);
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();
            putCount.incrementAndGet();
            return CandyMetadata.from(updated);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Metadata-only rewrite replacing the live Candy's tag set (S3 PutObjectTagging, and
     * DeleteObjectTagging with {@link ObjectTags#EMPTY}). Like {@link #setCandyAcl} it appends a new
     * locator with a fresh HLC over the same parts, keeping the ETag, the creation time (S3
     * {@code Last-Modified}), the ACL, the metadata and every other locator field.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code key}
     */
    public CandyMetadata setCandyTags(CandyKey key, ObjectTags tags) {
        Validation.checkCandyKey(key, config.sizeLimits());
        ObjectTags newTags = ObjectTags.orEmpty(tags);
        newTags.validate();
        lock.writeLock().lock();
        try {
            rejectIfStalled();
            CandyLocator current = resolveLiveLocked(key)
                    .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
            CandyLocator updated = current.withTags(hlc.tick(), newTags);
            me.predatorray.candybox.common.serial.CandyLocatorSerializer.serialize(updated,
                    config.sizeLimits().maxLocatorBytes());
            Mutation mutation = new Mutation(key, updated);
            wal.append(mutation);
            active.put(mutation);
            maybeFlushLocked();
            putCount.incrementAndGet();
            return CandyMetadata.from(updated);
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ---- reads -----------------------------------------------------------------------------

    /** Returns metadata for a live Candy, or throws {@link CandyNotFoundException}. */
    public CandyMetadata headCandy(CandyKey key) {
        return headCandy(key, acl -> { });
    }

    /** Checks the ACL of the same resolved version whose metadata is returned. */
    public CandyMetadata headCandy(CandyKey key, Consumer<ObjectAcl> authorizeSource) {
        CandyLocator locator = resolveLive(key)
                .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
        authorizeSource.accept(locator.acl());
        headCount.incrementAndGet();
        return CandyMetadata.from(locator);
    }

    /**
     * Streams a Candy's bytes to {@code out}, validating each part's end-to-end CRC32C, and returns
     * its metadata. A single-PUT Candy is one Part so this reduces to a single end-to-end check;
     * multipart Candies validate per part as they stream.
     *
     * @throws CandyNotFoundException if there is no live Candy at {@code key}
     */
    public CandyMetadata getCandy(CandyKey key, OutputStream out) {
        return getCandy(key, out, Long.MAX_VALUE);
    }

    /**
     * {@link #getCandy(CandyKey, OutputStream)}, refusing up front (before any bytes are read) a
     * Candy longer than {@code maxBytes}.
     *
     * @throws LimitExceededException if the Candy is longer than {@code maxBytes}
     */
    public CandyMetadata getCandy(CandyKey key, OutputStream out, long maxBytes) {
        return getCandy(key, out, maxBytes, acl -> { });
    }

    /** Checks the resolved version's ACL before reading any of its bytes. */
    public CandyMetadata getCandy(CandyKey key, OutputStream out, long maxBytes,
                                   Consumer<ObjectAcl> authorizeSource) {
        CandyLocator locator = resolveLive(key)
                .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
        authorizeSource.accept(locator.acl());
        checkReadSize(locator.contentLength(), maxBytes);
        syrupReader.readParts(locator.parts(), out);
        getCount.incrementAndGet();
        return CandyMetadata.from(locator);
    }

    /**
     * Streams a byte window of a Candy to {@code out}, S3 / HTTP {@code Range: bytes=A-B} semantics
     * (both ends inclusive). {@code firstByte} and {@code lastByte} are resolved against the
     * Candy's total length:
     *
     * <ul>
     *   <li>{@code firstByte >= 0, lastByte >= firstByte} → that explicit window;</li>
     *   <li>{@code lastByte < 0} → "from firstByte to end" ({@code bytes=A-});</li>
     *   <li>{@code firstByte < 0, lastByte >= 0} → suffix range ({@code bytes=-N}); the last
     *       {@code lastByte} bytes of the object.</li>
     * </ul>
     *
     * <p>A range that lies entirely beyond {@code contentLength} fails with
     * {@link IllegalArgumentException}; a range that overhangs is clamped at the end. Per-chunk
     * CRC32C still validates; the part-level CRC is not verified for a partial slice (see
     * {@link me.predatorray.candybox.lsm.syrup.SyrupReader#readRange}).
     *
     * @return a {@link RangeReadResult} carrying the resolved {@code firstByte}/{@code lastByte},
     *         the {@code totalLength}, and the Candy metadata
     * @throws CandyNotFoundException     if there is no live Candy at {@code key}
     * @throws IllegalArgumentException   if the resolved range is not satisfiable (S3
     *                                    {@code InvalidRange})
     */
    public RangeReadResult getCandyRange(CandyKey key, long firstByte, long lastByte,
                                         OutputStream out) {
        return getCandyRange(key, firstByte, lastByte, out, Long.MAX_VALUE);
    }

    /**
     * {@link #getCandyRange(CandyKey, long, long, OutputStream)}, refusing up front a resolved
     * window longer than {@code maxBytes}.
     *
     * @throws LimitExceededException if the resolved window is longer than {@code maxBytes}
     */
    public RangeReadResult getCandyRange(CandyKey key, long firstByte, long lastByte,
                                         OutputStream out, long maxBytes) {
        return getCandyRange(key, firstByte, lastByte, out, maxBytes, acl -> { });
    }

    /** Checks the resolved version's ACL before returning range information or reading bytes. */
    public RangeReadResult getCandyRange(CandyKey key, long firstByte, long lastByte,
                                         OutputStream out, long maxBytes,
                                         Consumer<ObjectAcl> authorizeSource) {
        return getCandyRange(key, firstByte, lastByte, out, maxBytes, 0, authorizeSource);
    }

    /** Checks source size against the resolved locator before range validation or reading bytes. */
    public RangeReadResult getCandyRange(CandyKey key, long firstByte, long lastByte,
                                         OutputStream out, long maxBytes, long minSourceBytesExclusive,
                                         Consumer<ObjectAcl> authorizeSource) {
        return getCandyRange(key, firstByte, lastByte, out, maxBytes, minSourceBytesExclusive,
                authorizeSource, CandyPrecondition.NONE);
    }

    /**
     * Also checks {@code sourcePrecondition} against the resolved version before reading bytes:
     * the client's cross-partition UploadPartCopy reads its source this way.
     */
    public RangeReadResult getCandyRange(CandyKey key, long firstByte, long lastByte,
                                         OutputStream out, long maxBytes, long minSourceBytesExclusive,
                                         Consumer<ObjectAcl> authorizeSource,
                                         CandyPrecondition sourcePrecondition) {
        checkSourceSizeConstraint(minSourceBytesExclusive);
        CandyLocator locator = resolveLive(key)
                .orElseThrow(() -> new CandyNotFoundException(box.value(), key.value()));
        authorizeSource.accept(locator.acl());
        CandyPrecondition.orNone(sourcePrecondition).check(locator);
        long total = locator.contentLength();
        checkSourceSize(total, minSourceBytesExclusive);
        long resolvedFirst;
        long resolvedLast;
        if (firstByte < 0 && lastByte < 0) {
            throw new IllegalArgumentException("Invalid range: neither bound supplied");
        }
        if (firstByte < 0) {
            // Suffix range: the last `lastByte` bytes.
            long suffix = lastByte;
            if (suffix <= 0) {
                throw new IllegalArgumentException("Suffix range must be positive");
            }
            if (suffix >= total) {
                resolvedFirst = 0;
            } else {
                resolvedFirst = total - suffix;
            }
            resolvedLast = total - 1;
        } else if (lastByte < 0) {
            // "From firstByte to end".
            resolvedFirst = firstByte;
            resolvedLast = total - 1;
        } else {
            resolvedFirst = firstByte;
            resolvedLast = Math.min(lastByte, total - 1);
        }
        if (total == 0 || resolvedFirst >= total) {
            throw new IllegalArgumentException("Range " + firstByte + "-" + lastByte
                    + " not satisfiable (object length " + total + ")");
        }
        if (resolvedLast < resolvedFirst) {
            throw new IllegalArgumentException("Range " + firstByte + "-" + lastByte
                    + " is empty after resolution");
        }
        checkReadSize(resolvedLast - resolvedFirst + 1, maxBytes);
        syrupReader.readRange(locator.parts(), resolvedFirst, resolvedLast, out);
        getCount.incrementAndGet();
        return new RangeReadResult(resolvedFirst, resolvedLast, total, CandyMetadata.from(locator));
    }

    private static void checkSourceSizeConstraint(long minSourceBytesExclusive) {
        if (minSourceBytesExclusive < 0) {
            throw new ValidationException("Minimum source size must be nonnegative");
        }
    }

    private static void checkSourceSize(long total, long minSourceBytesExclusive) {
        if (minSourceBytesExclusive > 0 && total <= minSourceBytesExclusive) {
            throw new SourceTooSmallException(total, minSourceBytesExclusive);
        }
    }

    private static void checkReadSize(long length, long maxBytes) {
        if (length > maxBytes) {
            throw new LimitExceededException("Read of " + length
                    + " bytes exceeds the single-response maximum of " + maxBytes
                    + " bytes; use range reads");
        }
    }

    /**
     * Result of a {@link #getCandyRange} call. {@code firstByte} and {@code lastByte} are the
     * resolved bounds the server emitted (both inclusive), {@code totalLength} is the whole object's
     * length, and {@code metadata} carries the Candy's content-type / user-metadata / created-at.
     */
    public record RangeReadResult(long firstByte, long lastByte, long totalLength,
                                  CandyMetadata metadata) {
        public long contentLength() {
            return lastByte - firstByte + 1;
        }
    }

    /** Convenience: fully read a (small) Candy into a byte array. */
    public byte[] getCandy(CandyKey key) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        getCandy(key, out);
        return out.toByteArray();
    }

    /**
     * Lists live Candies whose key starts with {@code prefix}, after {@code startAfter}, up to
     * {@code maxKeys}. Tombstones are suppressed; the result carries a continuation cursor. A thin
     * forward wrapper over {@link #scanCandies(ScanQuery)}.
     */
    public ListResult listCandies(String prefix, String startAfter, int maxKeys) {
        CandyKey cursor = startAfter == null ? null : CandyKey.of(startAfter);
        return scanCandies(ScanQuery.forward(prefix, cursor, maxKeys));
    }

    /**
     * Lists live Candies over a {@link ScanQuery}: an optional {@code [start, end)} window, optionally
     * narrowed to a prefix, walked forward or in reverse, paged by the query's cursor and limit.
     * Tombstones are suppressed; the result's {@code nextStartAfter} is the continuation cursor for the
     * next page in the same direction (or {@code null} when exhausted).
     *
     * <p>With a delimiter, a key containing it after the prefix rolls up into a common prefix that
     * counts as one row, and the merged iterator seeks past the rest of that prefix in place: a
     * target inside an already loaded SSTable block costs no read. The
     * cursor may then be a common prefix (the last row of a previous page); the scan resumes past it.
     */
    public ListResult scanCandies(ScanQuery query) {
        int limit = query.effectiveMaxKeys();
        boolean forward = query.direction() == ScanDirection.FORWARD;

        lock.readLock().lock();
        try {
            // Normalize the prefix into [lower, upper) and intersect it with any explicit bounds.
            CandyKey lower = query.startInclusive();
            CandyKey upper = query.endExclusive();
            if (query.prefix() != null && !query.prefix().isEmpty()) {
                CandyKey prefixLower = CandyKey.of(query.prefix());
                byte[] succ = me.predatorray.candybox.common.util.Bytes
                        .prefixSuccessor(prefixLower.utf8Bytes());
                lower = maxKey(lower, prefixLower);
                upper = minKey(upper, succ == null ? null : CandyKey.ofUtf8(succ));
            }
            CandyKey cursor = query.cursorExclusive();
            String delimiter = query.delimiter();
            String prefix = query.prefix() == null ? "" : query.prefix();
            if (delimiter != null && forward && cursor != null
                    && cursor.value().equals(commonPrefix(cursor.value(), prefix, delimiter))) {
                // Reverse needs no skip: every key under the cursor prefix sorts at or above it.
                CandyKey past = prefixSuccessor(cursor.value());
                if (past == null) {
                    return new ListResult(List.of(), null);
                }
                lower = maxKey(lower, past);
            }

            MergingIterator merged = mergedView(lower, upper, cursor, query.direction());
            List<RangeTombstone> rangeTombstones = gatherRangeTombstonesLocked();
            List<ListResult.ListEntry> entries = new ArrayList<>();
            List<String> commonPrefixes = new ArrayList<>();
            String last = null;
            String next = null;
            while (merged.hasNext()) {
                Mutation m = merged.next();
                CandyKey key = m.key();
                if (isShadowedByRange(rangeTombstones, key, m.hlc())) {
                    continue; // a newer range tombstone deletes this key
                }
                if (cursor != null) {
                    int c = key.compareTo(cursor);
                    if (forward ? c <= 0 : c >= 0) {
                        continue; // cursor is exclusive in the scan direction
                    }
                }
                if (forward) {
                    if (lower != null && key.compareTo(lower) < 0) {
                        continue;
                    }
                    if (upper != null && key.compareTo(upper) >= 0) {
                        break; // ascending: past the window's exclusive upper bound
                    }
                } else {
                    if (upper != null && key.compareTo(upper) >= 0) {
                        continue;
                    }
                    if (lower != null && key.compareTo(lower) < 0) {
                        break; // descending: below the window's inclusive lower bound
                    }
                }
                if (entries.size() + commonPrefixes.size() == limit) {
                    next = last;
                    break;
                }
                String rolled = delimiter == null ? null
                        : commonPrefix(key.value(), prefix, delimiter);
                if (rolled == null) {
                    CandyLocator loc = m.locator();
                    entries.add(new ListResult.ListEntry(key, loc.contentLength(),
                            loc.createdAtMillis(), loc.etagCrc32c(), Math.max(1, loc.partCount()),
                            loc.etag()));
                    last = key.value();
                    continue;
                }
                commonPrefixes.add(rolled);
                last = rolled;
                // Skip the rest of this common prefix; the window checks above drop any straggler.
                if (forward) {
                    lower = prefixSuccessor(rolled);
                    if (lower == null) {
                        break;
                    }
                    merged.seek(lower);
                } else {
                    upper = CandyKey.of(rolled);
                    merged.seek(upper);
                }
            }
            listCount.incrementAndGet();
            return new ListResult(entries, next, commonPrefixes);
        } finally {
            lock.readLock().unlock();
        }
    }

    // ---- compaction (execution exposed; scheduling is Phase 3) ------------------------------

    /**
     * Commits a compaction's manifest edit (swap inputs for output) and refreshes the SSTable readers.
     * The removed input ledgers become pending deletes in the same edit (stamped with the time they
     * left the committed manifest) for GC to delete after the grace period.
     */
    public void applyCompaction(ManifestEdit edit) {
        lock.writeLock().lock();
        try {
            long now = clock.currentTimeMillis();
            Map<Long, Long> obsolete = new LinkedHashMap<>();
            for (Long removed : edit.removedTableLedgerIds()) {
                obsolete.put(removed, now);
            }
            // fencing-gated: throws if this owner has been superseded
            manifest.apply(edit.withAddedPendingDeletes(obsolete));
            for (SSTableMeta added : edit.addedTables()) {
                readers.computeIfAbsent(added.ledgerId(), id -> new SSTableReader(ledgerStore, id));
            }
            for (Long removed : edit.removedTableLedgerIds()) {
                SSTableReader r = readers.remove(removed);
                if (r != null) {
                    r.close();
                }
            }
            recomputeOrphanSyrupsLocked(now);
            compactionCount.incrementAndGet();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Recomputes which live Syrups are no longer referenced by any SSTable, in-flight multipart upload,
     * the active memtable, or the currently open write Syrup, recording newly-orphaned ones with the
     * time first seen. A cross-partition zero-copy put can re-reference an orphan, so pending entries
     * that are referenced again are dropped; {@link #zeroCopyPut} also clears them eagerly, since a
     * Syrup can be re-referenced and orphaned again between two recomputes. Called under the write
     * lock after a manifest change.
     */
    private void recomputeOrphanSyrupsLocked(long now) {
        java.util.Set<Long> referenced = referencedSyrupsLocked();
        pendingOrphanSyrups.keySet().removeIf(referenced::contains);
        for (Long syrup : manifest.current().liveSyrups()) {
            if (!referenced.contains(syrup)) {
                pendingOrphanSyrups.putIfAbsent(syrup, now);
            }
        }
    }

    /**
     * Claims the orphaned Syrups that have been pending since at or before {@code asOfMillis} and are
     * in neither this partition's current references nor {@code foreignReferencedSyrups}, moving
     * them from the live set to the pending deletes via a fencing-gated manifest edit (keeping their
     * orphan time, so they are due at once). References are re-validated under the write lock, so a
     * Syrup re-referenced since it was orphaned is never claimed.
     */
    public java.util.List<Long> claimReclaimableSyrups(long asOfMillis,
                                                       java.util.Set<Long> foreignReferencedSyrups) {
        lock.writeLock().lock();
        try {
            java.util.Set<Long> referenced = referencedSyrupsLocked();
            pendingOrphanSyrups.keySet().removeIf(referenced::contains);
            Map<Long, Long> claimed = new LinkedHashMap<>();
            for (Map.Entry<Long, Long> e : pendingOrphanSyrups.entrySet()) {
                if (e.getValue() <= asOfMillis && !foreignReferencedSyrups.contains(e.getKey())) {
                    claimed.put(e.getKey(), e.getValue());
                }
            }
            if (!claimed.isEmpty()) {
                manifest.apply(ManifestEdit.builder()
                        .removedSyrups(claimed.keySet())
                        .addedPendingDeletes(claimed)
                        .build());
                claimed.keySet().forEach(pendingOrphanSyrups::remove);
                unflushedSyrups.removeAll(claimed.keySet());
            }
            return new java.util.ArrayList<>(claimed.keySet());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Test hook: records {@code syrupId} as a pending orphan since {@code sinceMillis}. */
    void trackPendingOrphan(long syrupId, long sinceMillis) {
        lock.writeLock().lock();
        try {
            pendingOrphanSyrups.put(syrupId, sinceMillis);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Pending-delete ledger ids (compacted-away SSTables, rotated or superseded WALs, superseded
     * manifests, claimed Syrups) that left the committed state at or before {@code asOfMillis} — the
     * GC reclaim set for this partition. Defensively excludes any ledger the state still uses.
     */
    public java.util.List<Long> reclaimableLedgers(long asOfMillis) {
        lock.readLock().lock();
        try {
            ManifestState state = manifest.current();
            java.util.List<Long> ids = new java.util.ArrayList<>();
            for (Map.Entry<Long, Long> e : state.pendingDeletes().entrySet()) {
                if (e.getValue() <= asOfMillis) {
                    ids.add(e.getKey());
                }
            }
            if (ids.isEmpty()) {
                return ids;
            }
            Set<Long> inUse = referencedSyrupsLocked();
            inUse.addAll(state.liveSyrups());
            state.tables().forEach(t -> inUse.add(t.ledgerId()));
            inUse.add(state.walLedgerId());
            inUse.add(wal.ledgerId());
            inUse.add(manifest.ledgerId());
            for (Iterator<Long> it = ids.iterator(); it.hasNext(); ) {
                long id = it.next();
                if (inUse.contains(id)) {
                    // A bookkeeping bug: something was scheduled for deletion while still in use.
                    LOG.warn("Not deleting pending ledger {} of box {}: it is still in use", id, box);
                    it.remove();
                }
            }
            return ids;
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Drops ledger ids from the pending deletes once GC has physically deleted them (fenced). */
    public void forgetDeletedLedgers(java.util.Collection<Long> ledgerIds) {
        if (ledgerIds.isEmpty()) {
            return;
        }
        lock.writeLock().lock();
        try {
            manifest.apply(ManifestEdit.builder()
                    .removedPendingDeletes(new LinkedHashSet<>(ledgerIds)).build());
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** All recovery roots, including allocations not yet flushed and durable pending deletes. */
    public Set<Long> retainedLedgers() {
        lock.readLock().lock();
        try {
            ManifestState state = manifest.current();
            Set<Long> retained = referencedSyrupsLocked();
            retained.addAll(unflushedSyrups);
            retained.addAll(state.liveSyrups());
            retained.addAll(state.pendingDeletes().keySet());
            state.tables().forEach(table -> retained.add(table.ledgerId()));
            retained.add(state.walLedgerId());
            retained.add(wal.ledgerId());
            retained.add(manifest.ledgerId());
            retained.remove(-1L);
            return retained;
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Test hook: this engine's Syrup writer. */
    SyrupManager syrupManagerForTest() {
        return syrupManager;
    }

    /** A consistent snapshot of the current LSM state (for compaction picking / inspection). */
    public ManifestState manifestState() {
        return manifest.current();
    }

    /** A snapshot of this engine's cumulative operational counters. */
    public BoxEngineStats stats() {
        return new BoxEngineStats(putCount.get(), deleteCount.get(), getCount.get(), headCount.get(),
                listCount.get(), flushCount.get(), compactionCount.get(), stallRejectionCount.get(),
                namespaceRenewals.get(), namespaceRejectedClaims.get(), namespaceRetirements.get(),
                namespaceCleanupBatches.get(), namespaceCleanupItems.get(), namespaceFailures.get());
    }

    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            closed = true;
            // Releasing a staged write waits (holding the write lock) for a chunk append that its
            // writer, running outside the lock, may have in flight: at most one BookKeeper add,
            // bounded by the add timeout. abortStaged waits the same way.
            for (StagedWrite write : openStaged) {
                write.markDone();
                syrupManager.release(write.stream);
            }
            openStaged.clear();
            for (SSTableReader r : readers.values()) {
                r.close();
            }
            readers.clear();
            wal.close();
            manifest.close();
            syrupManager.close();
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ---- internals -------------------------------------------------------------------------

    /**
     * A previously stored idempotent result for {@code token}, or {@code null} if none (or no token).
     * Checked both on the unlocked fast path (to skip the write lock for an obvious retry) and again
     * under the write lock, so two concurrent retries that both miss the fast path cannot both apply
     * the mutation — the second sees the first's cached result and returns it.
     */
    private CandyMetadata idempotentResult(String token) {
        return token == null ? null : idempotencyCache.get(token);
    }

    private void rejectIfStalled() {
        int l0 = manifest.current().level0().size();
        if (l0 >= config.l0StallThreshold()) {
            stallRejectionCount.incrementAndGet();
            throw new BusyException("Box " + box + " is write-stalled: " + l0 + " L0 SSTables");
        }
    }

    private Optional<CandyLocator> resolveLive(CandyKey key) {
        lock.readLock().lock();
        try {
            return resolveLiveLocked(key);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Evaluates a write precondition against {@code key}'s live version; caller holds the write
     * lock, so nothing can change the key between this check and the caller's commit.
     */
    private void checkPreconditionLocked(CandyKey key, CandyPrecondition precondition) {
        if (!precondition.isNone()) {
            precondition.check(resolveLiveLocked(key).orElse(null));
        }
    }

    /** Resolves a key to its live locator; caller must hold the read or write lock. */
    private Optional<CandyLocator> resolveLiveLocked(CandyKey key) {
        CandyLocator best = active.get(key).orElse(null);
        for (SSTableReader reader : readers.values()) {
            if (reader.minKey().compareTo(key) <= 0 && reader.maxKey().compareTo(key) >= 0) {
                Optional<CandyLocator> candidate = reader.get(key);
                if (candidate.isPresent()
                        && (best == null || candidate.get().hlc().isAfter(best.hlc()))) {
                    best = candidate.get();
                }
            }
        }
        if (best == null || best.isTombstone()) {
            return Optional.empty();
        }
        // A range tombstone newer than the best point locator shadows the key (range delete).
        Hlc deleteFloor = maxRangeTombstoneCoveringLocked(key);
        if (deleteFloor != null && deleteFloor.isAfter(best.hlc())) {
            return Optional.empty();
        }
        return Optional.of(best);
    }

    /**
     * The highest HLC among range tombstones covering {@code key} across the memtable and every open
     * SSTable. Range tombstones can extend beyond a table's point-key range, so this consults all
     * readers (they are few; tombstones merge away at compaction). Caller holds the lock.
     */
    private Hlc maxRangeTombstoneCoveringLocked(CandyKey key) {
        Hlc max = active.maxRangeTombstoneCovering(key);
        for (SSTableReader reader : readers.values()) {
            Hlc h = reader.maxRangeTombstoneCovering(key);
            if (h != null && (max == null || h.isAfter(max))) {
                max = h;
            }
        }
        return max;
    }

    /** The union of range tombstones across the memtable and all open SSTables. Caller holds the lock. */
    private List<RangeTombstone> gatherRangeTombstonesLocked() {
        List<RangeTombstone> all = new ArrayList<>(active.rangeTombstones());
        for (SSTableReader reader : readers.values()) {
            all.addAll(reader.rangeTombstones());
        }
        return all;
    }

    /** Whether a range tombstone newer than {@code keyHlc} covers {@code key} (so it is deleted). */
    private static boolean isShadowedByRange(List<RangeTombstone> rangeTombstones, CandyKey key,
                                             Hlc keyHlc) {
        for (RangeTombstone rt : rangeTombstones) {
            if (rt.hlc().isAfter(keyHlc) && rt.covers(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds a tombstone-suppressed merged view over the window {@code [lower, upper)} in the given
     * direction, seeking each source to the appropriate bound and pruning SSTables that cannot overlap
     * the window. The caller still applies exact bound/cursor filtering on the emitted keys.
     */
    private MergingIterator mergedView(CandyKey lower, CandyKey upper, CandyKey cursor,
                                       ScanDirection direction) {
        List<Iterator<Mutation>> sources = new ArrayList<>();
        Memtable mem = active;
        if (direction == ScanDirection.FORWARD) {
            CandyKey seek = maxKey(lower, cursor);
            sources.add(new ReopeningIterator(k -> k == null ? mem.iterator() : mem.iterator(k), seek,
                    direction));
            for (SSTableReader reader : readers.values()) {
                if (overlapsWindow(reader.minKey(), reader.maxKey(), lower, upper)) {
                    sources.add(reader.scan(seek));
                }
            }
        } else {
            CandyKey seekUpper = minKey(upper, cursor);
            sources.add(new ReopeningIterator(k -> k == null ? mem.descendingIterator()
                    : mem.descendingIterator(k), seekUpper, direction));
            for (SSTableReader reader : readers.values()) {
                if (overlapsWindow(reader.minKey(), reader.maxKey(), lower, upper)) {
                    sources.add(reader.scanReverse(seekUpper));
                }
            }
        }
        return new MergingIterator(sources, true, direction);
    }

    /**
     * The common prefix {@code key} rolls up into: {@code key} up to and including the first
     * {@code delimiter} after {@code prefix}, or {@code null} if it has none (or lies outside the prefix).
     */
    private static String commonPrefix(String key, String prefix, String delimiter) {
        if (!key.startsWith(prefix)) {
            return null;
        }
        int idx = key.indexOf(delimiter, prefix.length());
        return idx < 0 ? null : key.substring(0, idx + delimiter.length());
    }

    /** The smallest key above every key starting with {@code prefix}, or {@code null} if none. */
    private static CandyKey prefixSuccessor(String prefix) {
        byte[] succ = me.predatorray.candybox.common.util.Bytes
                .prefixSuccessor(prefix.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return succ == null ? null : CandyKey.ofUtf8(succ);
    }

    /** Whether {@code [minKey, maxKey]} overlaps the half-open window {@code [lower, upper)}. */
    private static boolean overlapsWindow(CandyKey minKey, CandyKey maxKey, CandyKey lower,
                                          CandyKey upper) {
        if (lower != null && maxKey.compareTo(lower) < 0) {
            return false;
        }
        if (upper != null && minKey.compareTo(upper) >= 0) {
            return false;
        }
        return true;
    }

    /** The greater of two nullable keys, where {@code null} means "unbounded below" (loses). */
    private static CandyKey maxKey(CandyKey a, CandyKey b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.compareTo(b) >= 0 ? a : b;
    }

    /** The lesser of two nullable keys, where {@code null} means "unbounded above" (loses). */
    private static CandyKey minKey(CandyKey a, CandyKey b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** Flushes the active memtable to an L0 SSTable if it has grown past the threshold. */
    private void maybeFlushLocked() {
        if (active.approximateSizeBytes() >= config.memtableFlushThresholdBytes()) {
            flushLocked();
        }
    }

    /** Forces a flush of the active memtable (visible for tests/operations). */
    public void flush() {
        lock.writeLock().lock();
        try {
            flushLocked();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void flushLocked() {
        Memtable flushing = active;
        if (flushing.isEmpty()) {
            recordSyrupsLocked();
            return;
        }
        L0Table table = writeL0(flushing);

        WriteAheadLog newWal = WriteAheadLog.create(ledgerStore, ledgerConfig(LedgerRole.WAL));
        // The rotated WAL's mutations are durable in the SSTable once this edit commits, and the
        // manifest then points at the new WAL, so it is no longer a recovery source.
        long now = clock.currentTimeMillis();
        manifest.apply(ManifestEdit.flush(table.meta(), table.syrups(), newWal.ledgerId(),
                table.maxHlc()).withAddedPendingDeletes(Map.of(wal.ledgerId(), now))
                .withRenameReceipts(new ArrayList<>(renameReceipts.values())));
        unflushedSyrups.clear();
        wal.close();
        wal = newWal;
        active = new Memtable();
        // A Syrup whose Candies were all superseded before this flush is an orphan already.
        recomputeOrphanSyrupsLocked(now);

        readers.put(table.meta().ledgerId(), new SSTableReader(ledgerStore, table.meta().ledgerId()));
        flushCount.incrementAndGet();
        LOG.debug("Flushed memtable of box {} to SSTable ledger {} ({} entries)", box,
                table.meta().ledgerId(), table.meta().entryCount());
    }

    private record L0Table(SSTableMeta meta, Set<Long> syrups, Hlc maxHlc) {
    }

    /**
     * A flush with nothing in the memtable still records the Syrups created since the last flush
     * (including those of open staged writes and idle lanes) in the live set, with one fenced
     * manifest edit, so a pre-handover flush leaves a successor able to reclaim them even if the
     * writes holding them never finish.
     */
    private void recordSyrupsLocked() {
        Set<Long> unrecorded = new LinkedHashSet<>(unflushedSyrups);
        unrecorded.addAll(stagingSyrupsLocked());
        unrecorded.removeAll(manifest.current().liveSyrups());
        if (!unrecorded.isEmpty()) {
            manifest.apply(ManifestEdit.builder().addedSyrups(unrecorded).build());
            recomputeOrphanSyrupsLocked(clock.currentTimeMillis());
        }
        unflushedSyrups.clear();
    }

    /**
     * Writes {@code flushing} to an L0 SSTable, collecting the Syrups it references (plus those created
     * since the last flush, for live-Syrup tracking / GC) and its max HLC.
     */
    private L0Table writeL0(Memtable flushing) {
        Set<Long> syrups = new LinkedHashSet<>(unflushedSyrups);
        // Staged writes still open (and idle lanes) join the live set now, not only when they end:
        // if this owner stops before they do, a successor still knows these Syrups and reclaims
        // whatever no committed write references. They stay pinned while open.
        syrups.addAll(stagingSyrupsLocked());
        Hlc maxHlc = Hlc.MIN;
        Iterator<Mutation> scan = flushing.iterator();
        while (scan.hasNext()) {
            Mutation m = scan.next();
            for (SegmentRef seg : m.locator().segments()) {
                syrups.add(seg.syrupId());
            }
            if (m.hlc().isAfter(maxHlc)) {
                maxHlc = m.hlc();
            }
        }
        for (RangeTombstone rt : flushing.rangeTombstones()) {
            if (rt.hlc().isAfter(maxHlc)) {
                maxHlc = rt.hlc();
            }
        }

        SSTableMeta table = sstableWriter.write(ledgerConfig(LedgerRole.SSTABLE), 0,
                flushing.iterator(), flushing.rangeTombstones());
        return new L0Table(table, syrups, maxHlc);
    }

    /** The quorum and metadata this Box's SSTable ledgers are created with, for compaction outputs. */
    public LedgerConfig sstableLedgerConfig() {
        return ledgerConfig(LedgerRole.SSTABLE);
    }

    private LedgerConfig ledgerConfig(LedgerRole role) {
        return roleConfig(config, ledgerStore, box, role);
    }

    private static LedgerConfig roleConfig(CandyboxConfig config, LedgerStore store, BoxName box,
                                           LedgerRole role) {
        Map<String, byte[]> metadata = new LinkedHashMap<>();
        metadata.put("candybox-role", role.name().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        metadata.put("candybox-box", box.value().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        metadata.putAll(store.allocationMetadata());
        return new LedgerConfig(config.quorum(role), metadata);
    }
}
