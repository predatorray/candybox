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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.config.SizeLimits;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.NotOwnerException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.exception.StorageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Buffered PUTs and parts above {@code syrupDedicatedThresholdBytes} write their bytes outside the
 * partition write lock (#275): other requests proceed meanwhile, the commit still stamps the HLC,
 * checks preconditions and appends to the WAL under the lock, and the in-flight bytes stay pinned
 * against GC until the commit or abort.
 */
class BoxEngineDedicatedWriteTest {

    private static final int CHUNK = 16;
    private static final int THRESHOLD = 4 * CHUNK;
    private static final long WAIT_SECONDS = 10;

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final ManualClock clock = new ManualClock(1_000);
    private final BoxEngine engine = BoxEngine.createNew(BoxName.of("dedicated-box"),
            config(THRESHOLD), store, 1, clock, 1L);

    private static CandyboxConfig config(long threshold) {
        return CandyboxConfig.builder()
                .sizeLimits(new SizeLimits(CHUNK, 1024, 8192, 256 << 10, 4_096))
                .syrupRolloverBytes(200)
                .syrupDedicatedThresholdBytes(threshold)
                .multipartMinPartBytes(1)
                .ledgerGcGraceMillis(0)
                .build();
    }

    @AfterEach
    void tearDown() {
        engine.close();
        store.close();
    }

    private static byte[] random(int n, long seed) {
        byte[] b = new byte[n];
        new Random(seed).nextBytes(b);
        return b;
    }

    private static String md5(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
    }

    /**
     * Serves {@code data}, but blocks after the first {@code pauseAt} bytes until released (or fails
     * there with an IOException), so a test can act while a PUT is midway through its bytes.
     */
    private static final class PausingStream extends InputStream {
        final CountDownLatch paused = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);
        private final byte[] data;
        private final int pauseAt;
        private volatile boolean fail;
        private int pos;

        PausingStream(byte[] data, int pauseAt) {
            this.data = data;
            this.pauseAt = pauseAt;
        }

        void release(boolean failInstead) {
            fail = failInstead;
            resume.countDown();
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (pos == pauseAt && resume.getCount() > 0) {
                paused.countDown();
                try {
                    resume.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            if (pos == pauseAt && fail) {
                throw new IOException("client went away");
            }
            if (pos >= data.length) {
                return -1;
            }
            int limit = pos < pauseAt ? pauseAt : data.length;
            int n = Math.min(len, limit - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
    }

    private CompletableFuture<CandyMetadata> putAsync(String key, InputStream in,
                                                      CandyPrecondition precondition) {
        return CompletableFuture.supplyAsync(() -> engine.putCandy(CandyKey.of(key), in, null,
                Map.of(), null, ObjectAcl.NONE, precondition));
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static Throwable failureOf(CompletableFuture<?> future) throws Exception {
        try {
            future.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        }
        throw new AssertionError("expected the future to fail");
    }

    @Test
    void otherRequestsProceedWhileALargePutWritesItsBytes() throws Exception {
        engine.putCandy(CandyKey.of("existing"), random(10, 1), null, Map.of(), null);
        byte[] big = random(20 * CHUNK + 5, 2);
        PausingStream in = new PausingStream(big, 10 * CHUNK);
        CompletableFuture<CandyMetadata> bigPut = putAsync("big", in, CandyPrecondition.NONE);
        assertThat(in.paused.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

        // The big PUT is midway through its bytes; with the write lock held for the whole PUT,
        // each of these would block until it finished.
        CompletableFuture<Void> others = CompletableFuture.runAsync(() -> {
            engine.putCandy(CandyKey.of("small"), random(7, 3), null, Map.of(), null);
            engine.headCandy(CandyKey.of("existing"));
            engine.getCandy(CandyKey.of("small"));
            engine.flush();
            engine.deleteCandy(CandyKey.of("existing"));
        });
        try {
            await(others);
        } catch (java.util.concurrent.TimeoutException blocked) {
            in.release(false); // let the PUT finish so the engine can close
            throw new AssertionError("requests blocked behind the large PUT's bytes", blocked);
        }
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("big")))
                .isInstanceOf(CandyNotFoundException.class);
        assertThat(engine.openStagedWrites()).isEqualTo(1);

        in.release(false);
        CandyMetadata meta = await(bigPut);
        assertThat(meta.contentLength()).isEqualTo(big.length);
        assertThat(meta.etag().render()).isEqualTo(md5(big));
        assertThat(engine.getCandy(CandyKey.of("big"))).isEqualTo(big);
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void largeAndSmallPutsStoreTheSameEtagAndBytesAsTheLockedPath() throws Exception {
        BoxEngine locked = BoxEngine.createNew(BoxName.of("locked-box"), config(0), store, 1,
                clock, 1L);
        try {
            for (int size : new int[] {0, 1, CHUNK, THRESHOLD, THRESHOLD + 1, 17 * CHUNK + 3}) {
                byte[] data = random(size, size);
                CandyKey key = CandyKey.of("k" + size);
                CandyMetadata viaEngine = engine.putCandy(key, data, "a/b", Map.of("m", "v"), null);
                CandyMetadata viaLocked = locked.putCandy(key, data, "a/b", Map.of("m", "v"), null);
                assertThat(viaEngine.etag()).isEqualTo(viaLocked.etag());
                assertThat(viaEngine.crc32c()).isEqualTo(viaLocked.crc32c());
                assertThat(viaEngine.etag().render()).isEqualTo(md5(data));
                assertThat(engine.getCandy(key)).isEqualTo(data);
                // Stream that is not a byte array: classified by reading past the threshold.
                CandyMetadata streamed = engine.putCandy(CandyKey.of("s" + size),
                        new java.io.BufferedInputStream(new ByteArrayInputStream(data)), "a/b",
                        Map.of(), null, ObjectAcl.NONE, CandyPrecondition.NONE);
                assertThat(streamed.etag()).isEqualTo(viaLocked.etag());
                assertThat(engine.getCandy(CandyKey.of("s" + size))).isEqualTo(data);
            }
        } finally {
            locked.close();
        }
    }

    @Test
    void aLargePutStoresEveryLocatorFieldTheLockedPathStores() {
        BoxEngine locked = BoxEngine.createNew(BoxName.of("locked-box"), config(0), store, 1,
                clock, 1L);
        try {
            me.predatorray.candybox.common.ObjectHeaders headers =
                    new me.predatorray.candybox.common.ObjectHeaders(Map.of(
                            me.predatorray.candybox.common.ObjectHeaders.CACHE_CONTROL, "no-store",
                            me.predatorray.candybox.common.ObjectHeaders.CONTENT_LANGUAGE, "en"));
            me.predatorray.candybox.common.ObjectTags tags =
                    new me.predatorray.candybox.common.ObjectTags(Map.of("project", "candy",
                            "empty", ""));
            ObjectAcl acl = new ObjectAcl("User:alice", List.of());
            byte[] data = random(1000, 14); // well past the 64-byte threshold
            CandyKey key = CandyKey.of("full");
            CandyMetadata viaEngine = engine.putCandy(key, new ByteArrayInputStream(data),
                    "text/plain", Map.of("m", "v"), headers, tags, "token-1", acl,
                    CandyPrecondition.NONE);
            CandyMetadata viaLocked = locked.putCandy(key, new ByteArrayInputStream(data),
                    "text/plain", Map.of("m", "v"), headers, tags, "token-1", acl,
                    CandyPrecondition.NONE);
            assertThat(engine.syrupManagerForTest().idleLaneSyrupIds()).isNotEmpty(); // dedicated

            me.predatorray.candybox.common.CandyLocator a = engine.resolveLocator(key);
            me.predatorray.candybox.common.CandyLocator b = locked.resolveLocator(key);
            assertThat(a.tags()).isEqualTo(tags).isEqualTo(b.tags());
            assertThat(a.headers()).isEqualTo(headers).isEqualTo(b.headers());
            assertThat(a.acl()).isEqualTo(acl).isEqualTo(b.acl());
            assertThat(a.type()).isEqualTo(b.type());
            assertThat(a.contentType()).isEqualTo("text/plain").isEqualTo(b.contentType());
            assertThat(a.userMetadata()).isEqualTo(Map.of("m", "v")).isEqualTo(b.userMetadata());
            assertThat(a.etag()).isEqualTo(b.etag());
            assertThat(a.extensions()).isEqualTo(b.extensions());
            assertThat(a.contentLength()).isEqualTo(b.contentLength());
            assertThat(a.crc32c()).isEqualTo(b.crc32c());
            assertThat(a.chunkSize()).isEqualTo(b.chunkSize());
            assertThat(viaEngine.etag()).isEqualTo(viaLocked.etag());

            // The idempotency token replays the first result instead of writing a new version.
            CandyMetadata replay = engine.putCandy(key, new ByteArrayInputStream(random(900, 15)),
                    "text/plain", Map.of(), headers, tags, "token-1", acl,
                    CandyPrecondition.NONE);
            assertThat(replay).isEqualTo(viaEngine);
            assertThat(engine.getCandy(key)).isEqualTo(data);
        } finally {
            locked.close();
        }
    }

    @Test
    void smallPutsStillShareTheOpenSyrup() {
        BoxEngine locked = BoxEngine.createNew(BoxName.of("locked-box"), config(0), store, 1,
                clock, 1L);
        try {
            int[] created = new int[2];
            BoxEngine[] engines = {engine, locked};
            for (int e = 0; e < 2; e++) {
                engines[e].putCandy(CandyKey.of("first"), random(5, 1), null, Map.of(), null);
                int ledgers = store.listLedgers().size();
                for (int i = 0; i < 8; i++) {
                    engines[e].putCandy(CandyKey.of("small-" + i), random(THRESHOLD, i), null,
                            Map.of(), null);
                }
                created[e] = store.listLedgers().size() - ledgers;
            }
            // Only Syrup rollovers (200 bytes here) open ledgers, exactly as on the locked path.
            assertThat(created[0]).isEqualTo(created[1]).isLessThan(8);
        } finally {
            locked.close();
        }
    }

    @Test
    void preconditionIsRecheckedWhenTheLargePutCommits() throws Exception {
        byte[] big = random(10 * CHUNK, 4);
        PausingStream in = new PausingStream(big, 6 * CHUNK);
        CompletableFuture<CandyMetadata> bigPut = putAsync("k", in,
                CandyPrecondition.MUST_NOT_EXIST);
        assertThat(in.paused.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        engine.putCandy(CandyKey.of("k"), new byte[] {9}, null, Map.of(), null);
        in.release(false);

        assertThat(failureOf(bigPut)).isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(CandyKey.of("k"))).containsExactly(9);
        assertThat(engine.openStagedWrites()).isZero();
        // A failing precondition is still caught before any byte is written.
        int ledgers = store.listLedgers().size();
        assertThatThrownBy(() -> engine.putCandy(CandyKey.of("k"), new ByteArrayInputStream(big),
                null, Map.of(), null, ObjectAcl.NONE, CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(store.listLedgers()).hasSize(ledgers);
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void theHlcIsStampedAtCommitSoTheLaterCommitWins() throws Exception {
        byte[] big = random(10 * CHUNK, 5);
        PausingStream in = new PausingStream(big, 6 * CHUNK);
        CompletableFuture<CandyMetadata> bigPut = putAsync("k", in, CandyPrecondition.NONE);
        assertThat(in.paused.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        CandyMetadata small = engine.putCandy(CandyKey.of("k"), new byte[] {1}, null, Map.of(),
                null);
        in.release(false);
        CandyMetadata large = await(bigPut);

        assertThat(large.hlc().isAfter(small.hlc())).isTrue();
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(big);
    }

    @Test
    void inFlightBytesStayPinnedThenAFailedPutLeavesReclaimableOrphans() throws Exception {
        byte[] big = random(30 * CHUNK, 6);
        PausingStream in = new PausingStream(big, 20 * CHUNK); // past one 200-byte Syrup
        CompletableFuture<CandyMetadata> bigPut = putAsync("big", in, CandyPrecondition.NONE);
        assertThat(in.paused.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

        Set<Long> before = engine.referencedSyrups();
        engine.putCandy(CandyKey.of("filler"), random(300, 7), null, Map.of(), null);
        engine.flush();
        clock.advance(10_000);
        Set<Long> pinned = engine.referencedSyrups();
        assertThat(pinned).containsAll(before);
        assertThat(engine.claimReclaimableSyrups(clock.currentTimeMillis(), Set.of()))
                .doesNotContainAnyElementsOf(pinned);
        Set<Long> held = engine.heldSyrups(0);
        assertThat(held).containsAll(pinned);

        in.release(true); // the client disconnects midway
        assertThat(failureOf(bigPut)).isInstanceOf(StorageException.class);
        assertThat(engine.openStagedWrites()).isZero();
        Set<Long> abandoned = new java.util.HashSet<>(pinned);
        abandoned.removeAll(engine.referencedSyrups());
        assertThat(abandoned).isNotEmpty();

        engine.putCandy(CandyKey.of("next"), new byte[1], null, Map.of(), null);
        engine.flush(); // joins the abandoned Syrups to the live set, where they are orphans
        clock.advance(10_000);
        List<Long> claimed = engine.claimReclaimableSyrups(clock.currentTimeMillis(), Set.of());
        assertThat(claimed).containsAll(abandoned);
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("big")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void closingTheEngineMidwayFailsTheLargePutAsNotOwner() throws Exception {
        BoxEngine other = BoxEngine.createNew(BoxName.of("closing-box"), config(THRESHOLD), store,
                1, clock, 1L);
        byte[] big = random(10 * CHUNK, 8);
        PausingStream in = new PausingStream(big, 6 * CHUNK);
        CompletableFuture<CandyMetadata> bigPut = CompletableFuture.supplyAsync(() ->
                other.putCandy(CandyKey.of("big"), in, null, Map.of(), null, ObjectAcl.NONE,
                        CandyPrecondition.NONE));
        assertThat(in.paused.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        other.close();
        in.release(false);
        assertThat(failureOf(bigPut)).isInstanceOf(NotOwnerException.class);
    }

    @Test
    void aStreamFailingBeforeTheThresholdWritesNothing() {
        engine.putCandy(CandyKey.of("first"), random(5, 1), null, Map.of(), null);
        int ledgers = store.listLedgers().size();
        PausingStream in = new PausingStream(random(10 * CHUNK, 12), 2 * CHUNK);
        in.release(true);
        assertThatThrownBy(() -> engine.putCandy(CandyKey.of("big"), in, null, Map.of(), null,
                ObjectAcl.NONE, CandyPrecondition.NONE)).isInstanceOf(StorageException.class);
        assertThat(store.listLedgers()).hasSize(ledgers);
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void largeWritesReuseLaneSyrupsInsteadOfALedgerEach() {
        engine.putCandy(CandyKey.of("first"), random(5, 1), null, Map.of(), null);
        int ledgers = store.listLedgers().size();
        for (int i = 0; i < 10; i++) { // 5 chunks = 100 bytes each; lanes roll at 200 bytes
            engine.putCandy(CandyKey.of("big-" + i), random(5 * CHUNK, i), null, Map.of(), null);
        }
        assertThat(store.listLedgers().size() - ledgers).isEqualTo(5);
        for (int i = 0; i < 10; i++) {
            assertThat(engine.getCandy(CandyKey.of("big-" + i))).isEqualTo(random(5 * CHUNK, i));
        }
        // An idle lane is pinned like the open Syrup, and a flush records it in the live set.
        engine.putCandy(CandyKey.of("half"), random(5 * CHUNK, 99), null, Map.of(), null);
        Set<Long> idle = engine.syrupManagerForTest().idleLaneSyrupIds();
        assertThat(idle).isNotEmpty();
        assertThat(engine.referencedSyrups()).containsAll(idle);
        engine.flush();
        assertThat(engine.manifestState().liveSyrups()).containsAll(idle);
    }

    @Test
    void aLaneFromThePoolRollsInsteadOfOverrunningTheSizeCap() {
        // 9 whole chunks (20-byte entries) and a 6-byte tail: the lane goes back holding 190 of
        // its 200 bytes, so the next write's first 20-byte chunk must go to a fresh lane.
        engine.putCandy(CandyKey.of("a"), random(9 * CHUNK + 6, 16), null, Map.of(), null);
        long laneA = engine.resolveLocator(CandyKey.of("a")).segments().get(0).syrupId();
        assertThat(engine.syrupManagerForTest().idleLaneSyrupIds()).contains(laneA);
        engine.putCandy(CandyKey.of("b"), random(5 * CHUNK, 17), null, Map.of(), null);
        assertThat(engine.resolveLocator(CandyKey.of("b")).segments())
                .extracting(me.predatorray.candybox.common.SegmentRef::syrupId)
                .doesNotContain(laneA);
        assertThat(engine.getCandy(CandyKey.of("b"))).isEqualTo(random(5 * CHUNK, 17));
    }

    /** Recovers {@code box} on a successor after {@code prior} closes, and reclaims what is due. */
    private List<Long> reclaimOnSuccessor(BoxName box, BoxEngine prior) {
        long manifestLedger = prior.manifestLedgerId();
        prior.close();
        BoxEngine successor = BoxEngine.recover(box, config(THRESHOLD), store, 2, clock,
                manifestLedger, 2L);
        try {
            clock.advance(10_000);
            return successor.claimReclaimableSyrups(clock.currentTimeMillis(), Set.of());
        } finally {
            successor.close();
        }
    }

    @Test
    void aFlushRecordsAnOpenWritesSyrupsSoASuccessorReclaimsThemAfterHandover() {
        for (boolean emptyMemtable : new boolean[] {true, false}) {
            BoxName box = BoxName.of(emptyMemtable ? "handover-empty" : "handover-busy");
            BoxEngine prior = BoxEngine.createNew(box, config(THRESHOLD), store, 1, clock, 1L);
            StagedWrite write = prior.beginStagedWrite();
            prior.appendStaged(write, random(3 * CHUNK, 13), 0, 3 * CHUNK);
            Set<Long> staged = write.stream.syrupIds();
            assertThat(staged).isNotEmpty();
            if (!emptyMemtable) {
                prior.putCandy(CandyKey.of("small"), new byte[] {1}, null, Map.of(), null);
            }
            prior.flush(); // e.g. the best-effort flush before a planned handover
            assertThat(prior.manifestState().liveSyrups()).containsAll(staged);
            assertThat(prior.referencedSyrups()).containsAll(staged); // still pinned while open

            // The owner stops with the write still open: its bytes were never committed.
            assertThat(reclaimOnSuccessor(box, prior)).containsAll(staged);
        }
    }

    @Test
    void anOversizedBodyFailsWithoutPublishing() {
        byte[] huge = random(4_096 + 1, 9);
        assertThatThrownBy(() -> engine.putCandy(CandyKey.of("huge"), huge, null, Map.of(), null))
                .isInstanceOf(LimitExceededException.class);
        assertThat(engine.openStagedWrites()).isZero();
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("huge")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void largePartsUploadOutsideTheLockAndComplete() throws Exception {
        String uploadId = engine.createMultipartUpload(CandyKey.of("mp"), null, Map.of());
        byte[] part1 = random(12 * CHUNK, 10);
        byte[] part2 = random(CHUNK, 11);
        BoxEngine.PartUploadResult r1 = engine.uploadPart(uploadId, 1, part1);
        BoxEngine.PartUploadResult r2 = engine.uploadPart(uploadId, 2, part2);
        assertThat(r1.md5Hex()).isEqualTo(md5(part1));
        assertThat(r1.partLength()).isEqualTo(part1.length);
        // One segment per Syrup the part filled (12 chunks of 20 bytes: two 200-byte Syrups).
        assertThat(engine.multipartUpload(uploadId).parts().get(1).segments()).hasSize(2);
        assertThatThrownBy(() -> engine.uploadPart("missing", 1, part1))
                .isInstanceOf(CandyNotFoundException.class);
        assertThat(engine.openStagedWrites()).isZero();

        engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, r1.crc32c(), r1.md5Hex()),
                new BoxEngine.PartCompletion(2, r2.crc32c(), r2.md5Hex())), null);
        byte[] whole = new byte[part1.length + part2.length];
        System.arraycopy(part1, 0, whole, 0, part1.length);
        System.arraycopy(part2, 0, whole, part1.length, part2.length);
        assertThat(engine.getCandy(CandyKey.of("mp"))).isEqualTo(whole);
    }
}
