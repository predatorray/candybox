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

import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.config.SizeLimits;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.NotOwnerException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.exception.ValidationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Staged (streamed) writes: bytes appended over several calls, published by one commit. */
class BoxEngineStagedWriteTest {

    private static final int CHUNK = 16;

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("staged-box");
    private final ManualClock clock = new ManualClock(1_000);
    private final CandyboxConfig config = CandyboxConfig.builder()
            .sizeLimits(new SizeLimits(CHUNK, 1024, 8192, 256 << 10, 1_000))
            .syrupRolloverBytes(200)
            .multipartMinPartBytes(1)
            .ledgerGcGraceMillis(0)
            .build();
    private final BoxEngine engine = BoxEngine.createNew(box, config, store, 1, clock, 1L);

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

    /** Appends {@code data} in uneven slices, interleaving an ordinary put after each slice. */
    private StagedWrite stage(byte[] data, int... slices) {
        StagedWrite write = engine.beginStagedWrite();
        int pos = 0;
        int i = 0;
        while (pos < data.length) {
            int n = Math.min(slices[i++ % slices.length], data.length - pos);
            engine.appendStaged(write, data, pos, n);
            engine.putCandy(CandyKey.of("other-" + pos), random(7, pos), null, Map.of(), null);
            pos += n;
        }
        return write;
    }

    @Test
    void committedPutReadsBackLikeASinglePutAcrossInterleavedWritesAndRollovers() throws Exception {
        byte[] data = random(523, 1);
        StagedWrite write = stage(data, 5, 40, 16, 3, 100);
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("big")))
                .isInstanceOf(me.predatorray.candybox.common.exception.CandyNotFoundException.class);
        CandyMetadata meta = engine.commitStagedPut(write, CandyKey.of("big"), "text/plain",
                Map.of("a", "b"), null, ObjectAcl.NONE, CandyPrecondition.NONE);

        assertThat(meta.contentLength()).isEqualTo(data.length);
        assertThat(meta.etag().render()).isEqualTo(md5(data));
        assertThat(engine.getCandy(CandyKey.of("big"))).isEqualTo(data);
        // Every chunk but the last is whole, so range reads across slice boundaries work.
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        engine.getCandyRange(CandyKey.of("big"), 37, 301, out);
        assertThat(out.toByteArray()).isEqualTo(java.util.Arrays.copyOfRange(data, 37, 302));
        assertThat(engine.openStagedWrites()).isZero();
        assertThatThrownBy(() -> engine.appendStaged(write, data, 0, 1))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    void emptyStagedPutStoresAnEmptyCandy() throws Exception {
        StagedWrite write = engine.beginStagedWrite();
        CandyMetadata meta = engine.commitStagedPut(write, CandyKey.of("empty"), null, Map.of(),
                null, ObjectAcl.NONE, CandyPrecondition.NONE);
        assertThat(meta.contentLength()).isZero();
        assertThat(meta.etag().render()).isEqualTo(md5(new byte[0]));
        assertThat(engine.getCandy(CandyKey.of("empty"))).isEmpty();
    }

    @Test
    void stagedPartJoinsTheUploadAndCompletes() throws Exception {
        String uploadId = engine.createMultipartUpload(CandyKey.of("mp"), null, Map.of());
        byte[] part1 = random(70, 2);
        BoxEngine.PartUploadResult r1 = engine.commitStagedPart(stage(part1, 9, 33), uploadId, 1);
        byte[] part2 = random(10, 3);
        BoxEngine.PartUploadResult r2 = engine.uploadPart(uploadId, 2, part2);
        assertThat(r1.partLength()).isEqualTo(70);
        assertThat(r1.md5Hex()).isEqualTo(md5(part1));

        engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, r1.crc32c(), r1.md5Hex()),
                new BoxEngine.PartCompletion(2, r2.crc32c(), r2.md5Hex())), null);
        byte[] whole = new byte[80];
        System.arraycopy(part1, 0, whole, 0, 70);
        System.arraycopy(part2, 0, whole, 70, 10);
        assertThat(engine.getCandy(CandyKey.of("mp"))).isEqualTo(whole);
    }

    @Test
    void stagedPartForAMissingUploadIsNotFoundAndClosesTheWrite() {
        StagedWrite write = stage(random(20, 4), 20);
        assertThatThrownBy(() -> engine.commitStagedPart(write, "nope", 1))
                .isInstanceOf(me.predatorray.candybox.common.exception.CandyNotFoundException.class);
        assertThat(write.isDone()).isTrue();
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void failedPreconditionPublishesNothing() {
        engine.putCandy(CandyKey.of("k"), new byte[]{1}, null, Map.of(), null);
        StagedWrite write = stage(random(40, 5), 40);
        assertThatThrownBy(() -> engine.commitStagedPut(write, CandyKey.of("k"), null, Map.of(),
                null, ObjectAcl.NONE, CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(CandyKey.of("k"))).containsExactly(1);
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void appendBeyondTheSizeLimitAbortsTheWrite() {
        StagedWrite write = engine.beginStagedWrite();
        engine.appendStaged(write, new byte[600], 0, 600);
        assertThatThrownBy(() -> engine.appendStaged(write, new byte[600], 0, 600))
                .isInstanceOf(LimitExceededException.class);
        assertThat(write.isDone()).isTrue();
        assertThat(engine.openStagedWrites()).isZero();
    }

    @Test
    void openWritePinsItsSyrupsUntilAbortedThenTheyBecomeReclaimable() {
        StagedWrite write = engine.beginStagedWrite();
        engine.appendStaged(write, random(300, 6), 0, 300); // spans more than one Syrup
        java.util.Set<Long> staged = write.stream.syrupIds();
        assertThat(staged).hasSizeGreaterThan(1);
        // Roll the open Syrup away from the staged bytes and flush them into the live set.
        engine.putCandy(CandyKey.of("filler"), random(300, 7), null, Map.of(), null);
        engine.flush();
        assertThat(engine.referencedSyrups()).containsAll(staged);
        clock.advance(10_000);
        assertThat(engine.claimReclaimableSyrups(clock.currentTimeMillis(), java.util.Set.of()))
                .doesNotContainAnyElementsOf(staged);

        engine.abortStaged(write);
        engine.putCandy(CandyKey.of("next"), new byte[1], null, Map.of(), null);
        engine.flush(); // the flush's manifest change recomputes the orphans
        clock.advance(10_000);
        java.util.Set<Long> live = engine.referencedSyrups();
        java.util.List<Long> claimed = engine.claimReclaimableSyrups(clock.currentTimeMillis(),
                java.util.Set.of());
        for (long syrup : staged) {
            if (!live.contains(syrup)) {
                assertThat(claimed).contains(syrup);
            }
        }
        assertThat(claimed).isNotEmpty();
    }

    @Test
    void closingTheEngineClosesItsStagedWrites() {
        BoxEngine other = BoxEngine.createNew(BoxName.of("other-box"), config, store, 1, clock, 1L);
        StagedWrite write = other.beginStagedWrite();
        other.appendStaged(write, new byte[5], 0, 5);
        other.close();
        assertThat(write.isDone()).isTrue();
        assertThatThrownBy(() -> other.appendStaged(write, new byte[5], 0, 5))
                .isInstanceOf(NotOwnerException.class);
        assertThatThrownBy(() -> engine.appendStaged(write, new byte[5], 0, 5))
                .isInstanceOf(ValidationException.class);
    }

    /** Distinct Syrups among {@code segments}, in order. */
    private static long syrupCount(java.util.List<me.predatorray.candybox.common.SegmentRef> segments) {
        return segments.stream().map(me.predatorray.candybox.common.SegmentRef::syrupId).distinct()
                .count();
    }

    @Test
    void interleavedStagedPartsKeepOneSegmentPerSyrupNotPerAppend() {
        String uploadId = engine.createMultipartUpload(CandyKey.of("mp"), null, Map.of());
        StagedWrite a = engine.beginStagedWrite();
        StagedWrite b = engine.beginStagedWrite();
        byte[] dataA = random(25 * CHUNK, 8); // 25 chunks: three 200-byte Syrups
        byte[] dataB = random(4 * CHUNK, 9);
        for (int i = 0; i < 25; i++) {
            engine.appendStaged(a, dataA, i * CHUNK, CHUNK);
            if (i < 4) {
                engine.appendStaged(b, dataB, i * CHUNK, CHUNK);
            }
            engine.putCandy(CandyKey.of("between-" + i), random(CHUNK, i), null, Map.of(), null);
        }
        engine.commitStagedPart(a, uploadId, 1);
        engine.commitStagedPart(b, uploadId, 2);
        var parts = engine.multipartUpload(uploadId).parts();
        // One segment per Syrup the part filled, not one per append (25 and 4 appends here).
        assertThat(parts.get(1).segments()).hasSize(3);
        assertThat(syrupCount(parts.get(1).segments())).isEqualTo(3);
        assertThat(parts.get(2).segments()).hasSize(1);
    }

    @Test
    void tenThousandInterleavedStagedPartsComplete() {
        CandyboxConfig many = CandyboxConfig.builder()
                .sizeLimits(new SizeLimits(CHUNK, 1024, 8192, 256 << 10, 0))
                .multipartMinPartBytes(1)
                .build();
        BoxEngine owner = BoxEngine.createNew(BoxName.of("many-parts"), many, store, 1, clock, 1L);
        try {
            String uploadId = owner.createMultipartUpload(CandyKey.of("big"), null, Map.of());
            int partsCount = 10_000;
            int chunksPerPart = 4; // like a 64 MiB part sent as 4 MiB appends, scaled down
            java.util.List<BoxEngine.PartCompletion> completions = new java.util.ArrayList<>();
            for (int n = 1; n <= partsCount; n += 2) {
                // Two parts in flight at once, their appends alternating.
                StagedWrite first = owner.beginStagedWrite();
                StagedWrite second = owner.beginStagedWrite();
                byte[] chunk = new byte[CHUNK];
                for (int c = 0; c < chunksPerPart; c++) {
                    owner.appendStaged(first, chunk, 0, CHUNK);
                    owner.appendStaged(second, chunk, 0, CHUNK);
                }
                BoxEngine.PartUploadResult r1 = owner.commitStagedPart(first, uploadId, n);
                BoxEngine.PartUploadResult r2 = owner.commitStagedPart(second, uploadId, n + 1);
                completions.add(new BoxEngine.PartCompletion(n, r1.crc32c(), r1.md5Hex()));
                completions.add(new BoxEngine.PartCompletion(n + 1, r2.crc32c(), r2.md5Hex()));
            }
            CandyMetadata meta = owner.completeMultipartUpload(uploadId, completions, null);
            assertThat(meta.contentLength()).isEqualTo((long) partsCount * chunksPerPart * CHUNK);
            assertThat(meta.partCount()).isEqualTo(partsCount);
        } finally {
            owner.close();
        }
    }
}
