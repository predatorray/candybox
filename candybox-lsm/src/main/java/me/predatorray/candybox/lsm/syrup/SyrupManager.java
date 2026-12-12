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
package me.predatorray.candybox.lsm.syrup;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongConsumer;
import me.predatorray.candybox.bookkeeper.LedgerConfig;
import me.predatorray.candybox.bookkeeper.LedgerStore;
import me.predatorray.candybox.bookkeeper.WritableLedger;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.checksum.Crc32c;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.StorageException;

/**
 * Writes Candy bytes into Syrups (data ledgers), chunked into fixed-size entries. Each chunk entry is
 * prefixed with its own crc32c for partial validation on streaming reads/retries.
 *
 * <p>One Syrup stays open across Candies and fills with their bytes contiguously; it rolls to a fresh
 * Syrup once it reaches the configured size cap. A Candy that straddles a rollover is described by
 * more than one {@link SegmentRef}. This shared-Syrup layout (rather than one Syrup per Candy) keeps
 * the ledger count down; the space-amplification tradeoff under deletes is documented in DESIGN.md.
 *
 * <p>Writes to the shared open Syrup ({@link #writeCandy}, and streams created with
 * {@link Stream#Stream()}) serialize on this manager. A staged stream ({@link #newStagedStream})
 * writes only to Syrups of its own and serializes on the stream instead, so staged streams can be
 * written concurrently with each other and with shared writes.
 */
public final class SyrupManager implements AutoCloseable {

    /** Per-chunk entry overhead: a 4-byte big-endian crc32c prefix. */
    static final int CHUNK_HEADER_BYTES = 4;

    private final LedgerStore ledgerStore;
    private final int chunkSize;
    private final long rolloverBytes;
    private final LedgerConfig syrupConfig;
    private final LongConsumer onSyrupCreated;

    private WritableLedger currentSyrup;
    private long bytesInCurrentSyrup;

    public SyrupManager(LedgerStore ledgerStore, CandyboxConfig config, LedgerConfig syrupConfig) {
        this(ledgerStore, config, syrupConfig, id -> { });
    }

    /**
     * @param onSyrupCreated told each new Syrup's id as soon as it is created, so the owner can
     *                       reclaim it even if the write that created it fails
     */
    public SyrupManager(LedgerStore ledgerStore, CandyboxConfig config, LedgerConfig syrupConfig,
                        LongConsumer onSyrupCreated) {
        this.ledgerStore = ledgerStore;
        this.chunkSize = config.sizeLimits().chunkSizeBytes();
        this.rolloverBytes = config.syrupRolloverBytes();
        this.syrupConfig = syrupConfig;
        this.onSyrupCreated = onSyrupCreated;
    }

    /**
     * Streams a Candy's bytes into Syrups.
     *
     * @param in the Candy content; read to EOF
     * @return the segments written, total length, whole-object CRC, and MD5 (the S3 ETag basis)
     */
    public synchronized SyrupWriteResult writeCandy(InputStream in) {
        Stream stream = new Stream();
        byte[] buf = new byte[chunkSize];
        try {
            int n;
            while ((n = readChunk(in, buf)) > 0) {
                append(stream, buf, 0, n);
            }
        } catch (IOException e) {
            throw new StorageException("Failed reading Candy content stream", e);
        }
        return finish(stream);
    }

    /**
     * The state of a Candy written across several calls (a staged, streamed upload): the segments
     * written so far, the running CRC32C and MD5, and the tail that does not yet fill a chunk. Every
     * chunk but the last is exactly the chunk size, as a single {@link #writeCandy} lays them out,
     * so the result reads (and range-reads) like any single-part Candy. Not thread-safe; callers
     * serialize the calls for one stream.
     */
    public static final class Stream {
        /** A staged stream writes to Syrups of its own (see {@link #newStagedStream}). */
        private final boolean ownSyrups;
        /** The lane this stream holds exclusively while it writes, if any. */
        private Lane lane;
        /**
         * Every Syrup this stream created or wrote to, recorded before its first chunk is
         * appended; readable without the stream's monitor (so a reader never waits for an
         * in-flight append).
         */
        private final java.util.Set<Long> touchedSyrups =
                java.util.concurrent.ConcurrentHashMap.newKeySet();
        private final Crc32c.Accumulator whole = new Crc32c.Accumulator();
        private final java.security.MessageDigest md5 = ObjectEtag.newMd5();
        private final List<SegmentRef> segments = new ArrayList<>();
        private long total;
        private long segSyrupId = -1;
        private long segFirst = -1;
        private long segLast = -1;
        private byte[] tail;
        private int tailLength;
        private boolean finished;

        /** A stream that shares the open Syrup with other writes ({@link #writeCandy}). */
        public Stream() {
            this(false);
        }

        private Stream(boolean ownSyrups) {
            this.ownSyrups = ownSyrups;
        }

        /** Bytes accepted so far, including the buffered tail. */
        public long length() {
            if (!ownSyrups) {
                return total + tailLength; // serialized by the manager's caller
            }
            synchronized (this) {
                return total + tailLength;
            }
        }

        /**
         * The Syrups this stream has created or written chunks into so far. Safe to call from
         * any thread while another appends: a Syrup is listed before any chunk goes to it.
         */
        public java.util.Set<Long> syrupIds() {
            return new java.util.LinkedHashSet<>(touchedSyrups);
        }
    }

    /** A lane Syrup and the bytes written to it so far; held by at most one stream at a time. */
    private static final class Lane {
        final WritableLedger ledger;
        long bytes;

        Lane(WritableLedger ledger) {
            this.ledger = ledger;
        }
    }

    /** The monitor that serializes calls for {@code stream}. */
    private Object monitor(Stream stream) {
        return stream.ownSyrups ? stream : this;
    }

    /**
     * A stream for a staged write whose bytes arrive over many calls, interleaved with other
     * writes. It writes to a <em>lane</em>: an open Syrup it holds exclusively until it finishes,
     * rather than the shared open Syrup, so its chunks stay contiguous: it has one segment per
     * Syrup it fills, however many appends it took, exactly like a {@link #writeCandy}. (Sharing
     * the open Syrup would split it at every interleaved write, and a multipart locator of such
     * parts could outgrow the locator cap.) A finished stream returns its lane to a small idle
     * pool (at most {@link #MAX_IDLE_LANES}; a lane past the size cap is closed), so later staged
     * writes keep filling the same ledgers and the ledger count stays bounded by the bytes written
     * and the number of writes in flight at once, not by the number of writes. {@link #release}
     * (an abandoned write) closes the lane instead of returning it.
     *
     * <p>Calls for a staged stream serialize on the stream, not on this manager, so they can run
     * outside the engine's write lock. Its Syrups are not reported to the manager's
     * {@code onSyrupCreated} callback; the caller tracks them through {@link Stream#syrupIds()}
     * while the write is open, and the idle lanes through {@link #idleLaneSyrupIds()}.
     */
    public Stream newStagedStream() {
        return new Stream(true);
    }

    /**
     * Closes a stream's own Syrup without finishing it (an abandoned staged write); its bytes stay
     * in the ledger for GC. Idempotent; a no-op for a stream sharing the open Syrup.
     */
    public void release(Stream stream) {
        synchronized (monitor(stream)) {
            stream.finished = true;
            stream.tail = null;
            closeOwnSyrup(stream);
        }
    }

    private static void closeOwnSyrup(Stream stream) {
        if (stream.lane != null) {
            Lane lane = stream.lane;
            stream.lane = null;
            closeQuietly(lane.ledger);
        }
    }

    private static void closeQuietly(WritableLedger ledger) {
        try {
            ledger.close();
        } catch (RuntimeException ignored) {
            // Already fenced or failed: nothing more is written to it either way.
        }
    }

    /** Idle lanes kept open for reuse by later staged writes, per manager (partition). */
    static final int MAX_IDLE_LANES = 4;

    // Idle lanes, most recently returned first. Guarded by itself.
    private final java.util.ArrayDeque<Lane> idleLanes = new java.util.ArrayDeque<>();
    // The ids of the idle lanes, readable without a monitor. A lane is added to a stream's
    // touchedSyrups before it leaves this set, so a reader that reads this set first and the open
    // streams' sets second never misses a lane in transit.
    private final java.util.Set<Long> idleLaneIds =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
    private boolean lanesClosed;

    /**
     * The ids of the idle lane Syrups: open, held by no stream, and kept for the next staged write.
     * Read this before the open streams' {@link Stream#syrupIds()} to see every lane.
     */
    public java.util.Set<Long> idleLaneSyrupIds() {
        return new java.util.HashSet<>(idleLaneIds);
    }

    /** Takes an idle lane for {@code stream}, or creates a fresh one. */
    private Lane checkoutLane(Stream stream) {
        Lane lane;
        synchronized (idleLanes) {
            lane = idleLanes.pollFirst();
        }
        if (lane == null) {
            lane = new Lane(ledgerStore.createLedger(syrupConfig));
            stream.touchedSyrups.add(lane.ledger.ledgerId());
        } else {
            stream.touchedSyrups.add(lane.ledger.ledgerId()); // before it leaves idleLaneIds
            idleLaneIds.remove(lane.ledger.ledgerId());
        }
        return lane;
    }

    /** Returns a finished stream's lane to the idle pool, or closes it if full or not wanted. */
    private void returnLane(Stream stream) {
        Lane lane = stream.lane;
        if (lane == null) {
            return;
        }
        stream.lane = null;
        if (lane.bytes < rolloverBytes) {
            synchronized (idleLanes) {
                if (!lanesClosed && idleLanes.size() < MAX_IDLE_LANES) {
                    idleLaneIds.add(lane.ledger.ledgerId());
                    idleLanes.addFirst(lane);
                    return;
                }
            }
        }
        closeQuietly(lane.ledger);
    }

    /**
     * Appends {@code len} bytes to {@code stream}: whole chunks go to Syrups now, and a remainder
     * shorter than a chunk is buffered (at most one chunk per stream) until more bytes or
     * {@link #finish} arrive.
     */
    public void append(Stream stream, byte[] data, int off, int len) {
        synchronized (monitor(stream)) {
            appendLocked(stream, data, off, len);
        }
    }

    private void appendLocked(Stream stream, byte[] data, int off, int len) {
        if (stream.finished) {
            throw new IllegalStateException("Stream already finished");
        }
        if (stream.tail == null) {
            stream.tail = new byte[chunkSize];
        }
        int pos = off;
        int end = off + len;
        while (pos < end) {
            int n = Math.min(chunkSize - stream.tailLength, end - pos);
            System.arraycopy(data, pos, stream.tail, stream.tailLength, n);
            stream.tailLength += n;
            pos += n;
            if (stream.tailLength == chunkSize) {
                writeChunk(stream, stream.tail, chunkSize);
                stream.tailLength = 0;
            }
        }
    }

    /** Writes the buffered tail (if any) as the last chunk and returns the whole Candy's result. */
    public SyrupWriteResult finish(Stream stream) {
        synchronized (monitor(stream)) {
            return finishLocked(stream);
        }
    }

    private SyrupWriteResult finishLocked(Stream stream) {
        if (stream.finished) {
            throw new IllegalStateException("Stream already finished");
        }
        if (stream.tailLength > 0) {
            writeChunk(stream, stream.tail, stream.tailLength);
            stream.tailLength = 0;
        }
        stream.finished = true;
        stream.tail = null;
        returnLane(stream);
        if (stream.segSyrupId != -1) {
            stream.segments.add(new SegmentRef(stream.segSyrupId, stream.segFirst, stream.segLast));
            stream.segSyrupId = -1;
        }
        return new SyrupWriteResult(List.copyOf(stream.segments), stream.total,
                stream.whole.value(), ObjectEtag.toHex(stream.md5.digest()));
    }

    private void writeChunk(Stream stream, byte[] buf, int n) {
        int entryLength = n + CHUNK_HEADER_BYTES;
        WritableLedger target;
        if (stream.ownSyrups) {
            // Roll a lane that this chunk would push past the size cap, including one just taken
            // from the idle pool (it may hold up to rolloverBytes - 1 bytes); a fresh lane is empty,
            // so this ends.
            while (stream.lane == null || (stream.lane.bytes > 0
                    && stream.lane.bytes + entryLength > rolloverBytes)) {
                if (stream.lane != null) {
                    closeOwnSyrup(stream);
                }
                stream.lane = checkoutLane(stream);
            }
            target = stream.lane.ledger;
        } else {
            rollIfNeeded(entryLength);
            target = currentSyrup;
        }

        long syrupId = target.ledgerId();
        stream.touchedSyrups.add(syrupId);
        if (syrupId != stream.segSyrupId) {
            if (stream.segSyrupId != -1) {
                stream.segments.add(new SegmentRef(stream.segSyrupId, stream.segFirst,
                        stream.segLast));
            }
            stream.segSyrupId = syrupId;
            stream.segFirst = -1;
        }

        int crc = Crc32c.of(buf, 0, n);
        byte[] entry = new byte[entryLength];
        entry[0] = (byte) (crc >>> 24);
        entry[1] = (byte) (crc >>> 16);
        entry[2] = (byte) (crc >>> 8);
        entry[3] = (byte) crc;
        System.arraycopy(buf, 0, entry, CHUNK_HEADER_BYTES, n);

        long entryId;
        if (stream.ownSyrups) {
            try {
                entryId = target.append(entry);
            } catch (RuntimeException e) {
                closeOwnSyrup(stream); // the staged write fails; its partial chunks are orphans
                throw e;
            }
            stream.lane.bytes += entryLength;
        } else {
            entryId = appendOrAbandon(entry);
            bytesInCurrentSyrup += entryLength;
        }
        if (stream.segFirst == -1) {
            stream.segFirst = entryId;
        } else if (entryId != stream.segLast + 1) {
            // Another Candy's chunks went into the same Syrup in between (a staged stream shares
            // the open Syrup with other writes): close the segment and start a new one.
            stream.segments.add(new SegmentRef(stream.segSyrupId, stream.segFirst,
                    stream.segLast));
            stream.segFirst = entryId;
        }
        stream.segLast = entryId;

        stream.whole.update(buf, 0, n);
        stream.md5.update(buf, 0, n);
        stream.total += n;
    }

    /**
     * Appends a chunk to the current Syrup. If the append fails — e.g. BookKeeper sealed/fenced the
     * ledger after bookie loss — the current Syrup is abandoned (for writes) so the next write rolls to
     * a fresh ledger instead of being permanently stuck on a dead one. The exception is rethrown so the
     * in-progress put fails; its partial chunks are left as orphans for GC. Already-written Candies in
     * the abandoned Syrup remain readable and referenced.
     */
    private long appendOrAbandon(byte[] entry) {
        try {
            return currentSyrup.append(entry);
        } catch (RuntimeException e) {
            currentSyrup = null;
            bytesInCurrentSyrup = 0;
            throw e;
        }
    }

    private void rollIfNeeded(int entryLength) {
        if (currentSyrup == null) {
            openFreshSyrup();
        } else if (bytesInCurrentSyrup > 0 && bytesInCurrentSyrup + entryLength > rolloverBytes) {
            currentSyrup.close();
            openFreshSyrup();
        }
    }

    private void openFreshSyrup() {
        currentSyrup = ledgerStore.createLedger(syrupConfig);
        bytesInCurrentSyrup = 0;
        onSyrupCreated.accept(currentSyrup.ledgerId());
    }

    /** Reads up to {@code buf.length} bytes, returning the count (0 only at immediate EOF). */
    private static int readChunk(InputStream in, byte[] buf) throws IOException {
        int off = 0;
        while (off < buf.length) {
            int r = in.read(buf, off, buf.length - off);
            if (r < 0) {
                break;
            }
            off += r;
        }
        return off;
    }

    /** The id of the Syrup currently open for writing, or -1 if none has been created yet. */
    public synchronized long currentSyrupId() {
        return currentSyrup == null ? -1 : currentSyrup.ledgerId();
    }

    @Override
    public synchronized void close() {
        if (currentSyrup != null) {
            currentSyrup.close();
            currentSyrup = null;
        }
        synchronized (idleLanes) {
            lanesClosed = true;
            for (Lane lane : idleLanes) {
                closeQuietly(lane.ledger);
            }
            idleLanes.clear();
        }
    }
}
