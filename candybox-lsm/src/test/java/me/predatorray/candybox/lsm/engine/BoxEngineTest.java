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

import java.nio.charset.StandardCharsets;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.BusyException;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.FencedException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.lsm.manifest.ManifestState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class BoxEngineTest {

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("my-box");
    private BoxEngine engine;

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
        store.close();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void putGetDeleteSurvivesFlush() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);

        engine.putCandy(CandyKey.of("fruit/apple"), bytes("red"), "text/plain",
                Map.of("color", "red"), null);
        engine.putCandy(CandyKey.of("fruit/banana"), bytes("yellow"), null, Map.of(), null);

        // Read from the memtable.
        assertThat(engine.getCandy(CandyKey.of("fruit/apple"))).isEqualTo(bytes("red"));
        assertThat(engine.headCandy(CandyKey.of("fruit/apple")).userMetadata())
                .containsEntry("color", "red");

        // Flush to L0 and read through the SSTable path.
        engine.flush();
        assertThat(engine.getCandy(CandyKey.of("fruit/apple"))).isEqualTo(bytes("red"));
        assertThat(engine.getCandy(CandyKey.of("fruit/banana"))).isEqualTo(bytes("yellow"));

        // Delete and confirm the tombstone shadows the value across the merged view.
        engine.deleteCandy(CandyKey.of("fruit/apple"));
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("fruit/apple")))
                .isInstanceOf(CandyNotFoundException.class);
        // The other key is unaffected.
        assertThat(engine.getCandy(CandyKey.of("fruit/banana"))).isEqualTo(bytes("yellow"));
    }

    @Test
    void multipartUploadAssemblesPartsAtCompleteAndIsReadableLikeASinglePut() {
        // Pin partMin low so the test's small parts are legal.
        CandyboxConfig cfg = CandyboxConfig.builder().multipartMinPartBytes(1).build();
        engine = BoxEngine.createNew(box, cfg, store, 1, new ManualClock(1000), 1L);

        String uploadId = engine.createMultipartUpload(CandyKey.of("big.bin"), "application/octet-stream",
                java.util.Map.of("k", "v"));
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("hello "));
        BoxEngine.PartUploadResult p2 = engine.uploadPart(uploadId, 2, bytes("candy"));
        BoxEngine.PartUploadResult p3 = engine.uploadPart(uploadId, 3, bytes("box"));

        CandyMetadata meta = engine.completeMultipartUpload(uploadId, java.util.List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c()),
                new BoxEngine.PartCompletion(2, p2.crc32c()),
                new BoxEngine.PartCompletion(3, p3.crc32c())), null);
        assertThat(meta.contentLength()).isEqualTo(14);
        assertThat(meta.contentType()).isEqualTo("application/octet-stream");
        assertThat(meta.userMetadata()).containsEntry("k", "v");

        // Full GET round-trips the concatenation.
        assertThat(engine.getCandy(CandyKey.of("big.bin"))).isEqualTo(bytes("hello candybox"));
        // Range GET works across part boundaries (part1 ends at byte 5).
        java.io.ByteArrayOutputStream cross = new java.io.ByteArrayOutputStream();
        engine.getCandyRange(CandyKey.of("big.bin"), 5, 7, cross);
        assertThat(cross.toByteArray()).isEqualTo(bytes(" ca"));
        // The upload record was dropped on Complete.
        assertThat(engine.multipartUpload(uploadId)).isNull();

        // The content tag covers every part (CRC32C of the part CRCs), with the client part count,
        // and HEAD, list and a zero-copy copy all report the same pair as Complete did.
        int tag = me.predatorray.candybox.common.checksum.Crc32c.of(java.nio.ByteBuffer.allocate(12)
                .putInt(p1.crc32c()).putInt(p2.crc32c()).putInt(p3.crc32c()).array());
        assertThat(meta.crc32c()).isEqualTo(tag);
        assertThat(meta.partCount()).isEqualTo(3);
        CandyMetadata head = engine.headCandy(CandyKey.of("big.bin"));
        assertThat(head.crc32c()).isEqualTo(tag);
        assertThat(head.partCount()).isEqualTo(3);
        ListResult.ListEntry row = engine.listCandies("big", null, 10).entries().get(0);
        assertThat(row.crc32c()).isEqualTo(tag);
        assertThat(row.partCount()).isEqualTo(3);
        CandyMetadata copy = engine.copyCandy(CandyKey.of("big.bin"), CandyKey.of("copy.bin"), null);
        assertThat(copy.crc32c()).isEqualTo(tag);
        assertThat(copy.partCount()).isEqualTo(3);
    }

    @Test
    void completeWithMismatchedCrcIsRejected() {
        CandyboxConfig cfg = CandyboxConfig.builder().multipartMinPartBytes(1).build();
        engine = BoxEngine.createNew(box, cfg, store, 1, new ManualClock(1000), 1L);

        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, java.util.Map.of());
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("payload"));
        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId, java.util.List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c() ^ 0x1)), null))
                .isInstanceOf(ValidationException.class);
        // Upload is still in flight after a failed Complete.
        assertThat(engine.multipartUpload(uploadId)).isNotNull();
    }

    @Test
    void uploadPartCopySlicesABytesRangeIntoAnInFlightUpload() {
        CandyboxConfig cfg = CandyboxConfig.builder().multipartMinPartBytes(1).build();
        engine = BoxEngine.createNew(box, cfg, store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("src"), bytes("hello candybox"), null, java.util.Map.of(), null);

        String uploadId = engine.createMultipartUpload(CandyKey.of("dst"), null, java.util.Map.of());
        BoxEngine.PartUploadResult copied = engine.uploadPartCopy(uploadId, 1,
                CandyKey.of("src"), 6, 13); // "candybox"
        assertThat(copied.partLength()).isEqualTo(8);
        engine.completeMultipartUpload(uploadId, java.util.List.of(
                new BoxEngine.PartCompletion(1, copied.crc32c())), null);
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("candybox"));
    }

    @Test
    void abortMultipartUploadIsIdempotentAndDropsTheRecord() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, java.util.Map.of());
        engine.uploadPart(uploadId, 1, bytes("part1"));

        engine.abortMultipartUpload(uploadId);
        assertThat(engine.multipartUpload(uploadId)).isNull();
        // Second abort is a no-op (mirrors S3 DELETE idempotency).
        engine.abortMultipartUpload(uploadId);
    }

    @Test
    void completeRejectsPartBelowMinimumExceptLast() {
        CandyboxConfig cfg = CandyboxConfig.builder().multipartMinPartBytes(8).build();
        engine = BoxEngine.createNew(box, cfg, store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, java.util.Map.of());
        BoxEngine.PartUploadResult tiny = engine.uploadPart(uploadId, 1, bytes("hi"));     // < 8 bytes
        BoxEngine.PartUploadResult big = engine.uploadPart(uploadId, 2, bytes("biggerthan8byte"));
        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId, java.util.List.of(
                new BoxEngine.PartCompletion(1, tiny.crc32c()),
                new BoxEngine.PartCompletion(2, big.crc32c())), null))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("below the multipart minimum");
    }

    @Test
    void rangeGetReturnsSliceOfStoredCandy() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("hello"), bytes("hello candybox"), null, Map.of(), null);

        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        BoxEngine.RangeReadResult r = engine.getCandyRange(CandyKey.of("hello"), 6, 9, out);
        assertThat(out.toByteArray()).isEqualTo(bytes("cand"));
        assertThat(r.firstByte()).isEqualTo(6);
        assertThat(r.lastByte()).isEqualTo(9);
        assertThat(r.totalLength()).isEqualTo(14);
        assertThat(r.contentLength()).isEqualTo(4);

        // Open-ended "bytes=6-": lastByte < 0 means "to end".
        java.io.ByteArrayOutputStream toEnd = new java.io.ByteArrayOutputStream();
        BoxEngine.RangeReadResult re = engine.getCandyRange(CandyKey.of("hello"), 6, -1, toEnd);
        assertThat(toEnd.toByteArray()).isEqualTo(bytes("candybox"));
        assertThat(re.firstByte()).isEqualTo(6);
        assertThat(re.lastByte()).isEqualTo(13);

        // Suffix "bytes=-3".
        java.io.ByteArrayOutputStream suffix = new java.io.ByteArrayOutputStream();
        BoxEngine.RangeReadResult rs = engine.getCandyRange(CandyKey.of("hello"), -1, 3, suffix);
        assertThat(suffix.toByteArray()).isEqualTo(bytes("box"));
        assertThat(rs.firstByte()).isEqualTo(11);
        assertThat(rs.lastByte()).isEqualTo(13);

        // Out-of-range request → InvalidRange (IllegalArgumentException).
        java.io.ByteArrayOutputStream sink = new java.io.ByteArrayOutputStream();
        assertThatThrownBy(() -> engine.getCandyRange(CandyKey.of("hello"), 100, 200, sink))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void overwriteReturnsLatestValueAcrossLevels() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        engine.flush(); // v1 now in an SSTable
        engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null); // v2 in the memtable
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void listCandiesHonoursPrefixStartAfterAndPaging() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("a/1"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("a/2"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("a/3"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("b/1"), bytes("x"), null, Map.of(), null);
        engine.flush();
        engine.putCandy(CandyKey.of("a/4"), bytes("x"), null, Map.of(), null); // in memtable

        // Prefix filter excludes "b/1".
        ListResult page1 = engine.listCandies("a/", null, 2);
        assertThat(page1.entries()).extracting(e -> e.key().value()).containsExactly("a/1", "a/2");
        assertThat(page1.isTruncated()).isTrue();

        ListResult page2 = engine.listCandies("a/", page1.nextStartAfter(), 100);
        assertThat(page2.entries()).extracting(e -> e.key().value()).containsExactly("a/3", "a/4");
        assertThat(page2.isTruncated()).isFalse();
    }

    @Test
    void boundedRangeScanHonoursHalfOpenWindowAcrossLevels() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        for (String k : new String[] {"a", "b", "c", "d", "e"}) {
            engine.putCandy(CandyKey.of(k), bytes("x"), null, Map.of(), null);
        }
        engine.flush();
        engine.putCandy(CandyKey.of("c2"), bytes("x"), null, Map.of(), null); // memtable, inside [b,e)

        ListResult result = engine.scanCandies(
                ScanQuery.forwardRange(CandyKey.of("b"), CandyKey.of("e"), 100));
        assertThat(result.entries()).extracting(e -> e.key().value())
                .containsExactly("b", "c", "c2", "d"); // 'a' excluded (< b), 'e' excluded (== end)
    }

    @Test
    void reverseScanListsDescendingAndPaginates() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("a/1"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("a/2"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("a/3"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("b/1"), bytes("x"), null, Map.of(), null);
        engine.flush();
        engine.putCandy(CandyKey.of("a/4"), bytes("x"), null, Map.of(), null); // memtable

        ListResult page1 = engine.scanCandies(
                ScanQuery.reverse("a/", null, null, null, 2));
        assertThat(page1.entries()).extracting(e -> e.key().value()).containsExactly("a/4", "a/3");
        assertThat(page1.isTruncated()).isTrue();

        ListResult page2 = engine.scanCandies(
                ScanQuery.reverse("a/", null, null, CandyKey.of(page1.nextStartAfter()), 100));
        assertThat(page2.entries()).extracting(e -> e.key().value()).containsExactly("a/2", "a/1");
        assertThat(page2.isTruncated()).isFalse();
    }

    @Test
    void copyCandyReusesSegmentsWithoutWritingNewSyrup() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("src"), bytes("payload"), "text/plain", Map.of("k", "v"), null);
        engine.flush(); // src now lives in an SSTable referencing one Syrup
        int syrupsBefore = engine.manifestState().referencedSyrups().size();

        engine.copyCandy(CandyKey.of("src"), CandyKey.of("dst"), null);

        // Both keys resolve to identical bytes and CRC; the source is still live.
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("payload"));
        assertThat(engine.getCandy(CandyKey.of("src"))).isEqualTo(bytes("payload"));
        assertThat(engine.headCandy(CandyKey.of("dst")).crc32c())
                .isEqualTo(engine.headCandy(CandyKey.of("src")).crc32c());

        // Zero-copy: no new Syrup ledger was written for the copy.
        engine.flush();
        assertThat(engine.manifestState().referencedSyrups()).hasSize(syrupsBefore);
    }

    @Test
    void copyWithMetadataReplacementStampsNewMetadataOverSharedParts() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("src"), bytes("payload"), "text/plain", Map.of("k", "v"), null);

        CandyMetadata copy = engine.copyCandy(CandyKey.of("src"), CandyKey.of("dst"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, "image/png",
                Map.of("n", "w"));

        assertThat(copy.contentType()).isEqualTo("image/png");
        assertThat(copy.userMetadata()).isEqualTo(Map.of("n", "w"));
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("payload"));
        // The source keeps its own metadata.
        assertThat(engine.headCandy(CandyKey.of("src")).contentType()).isEqualTo("text/plain");
        assertThat(engine.headCandy(CandyKey.of("src")).userMetadata()).isEqualTo(Map.of("k", "v"));
    }

    @Test
    void selfCopyIsAllowedOnlyAsMetadataReplacement() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        CandyMetadata original = engine.putCandy(CandyKey.of("k"), bytes("payload"), "text/plain",
                Map.of("old", "1"), null);

        CandyMetadata updated = engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, "text/html",
                Map.of("new", "2"));

        assertThat(updated.hlc()).isGreaterThan(original.hlc());
        assertThat(updated.crc32c()).isEqualTo(original.crc32c());
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("payload"));
        assertThat(engine.headCandy(CandyKey.of("k")).contentType()).isEqualTo("text/html");
        assertThat(engine.headCandy(CandyKey.of("k")).userMetadata()).isEqualTo(Map.of("new", "2"));
        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, null, null))
                .isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> engine.renameCandy(CandyKey.of("k"), CandyKey.of("k"), null))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    void metadataReplacingCopyStillEvaluatesPreconditions() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("k"), bytes("payload"), "text/plain", Map.of("old", "1"), null);

        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.MUST_NOT_EXIST, CandyPrecondition.NONE,
                "text/html", Map.of("new", "2")))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.headCandy(CandyKey.of("k")).userMetadata()).isEqualTo(Map.of("old", "1"));
    }

    @Test
    void renameCandyMovesKeyAtomicallyAndSurvivesFlush() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("old"), bytes("payload"), null, Map.of(), null);

        engine.renameCandy(CandyKey.of("old"), CandyKey.of("new"), null);
        assertThat(engine.getCandy(CandyKey.of("new"))).isEqualTo(bytes("payload"));
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("old")))
                .isInstanceOf(CandyNotFoundException.class);

        // Survives a flush to the SSTable path.
        engine.flush();
        assertThat(engine.getCandy(CandyKey.of("new"))).isEqualTo(bytes("payload"));
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("old")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void renameIsIdempotentUnderRetryToken() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("old"), bytes("payload"), null, Map.of(), null);

        CandyMetadata first = engine.renameCandy(CandyKey.of("old"), CandyKey.of("new"), "tok-1");
        // The retry must not throw CandyNotFound (source already gone) — the token replays the result.
        CandyMetadata retry = engine.renameCandy(CandyKey.of("old"), CandyKey.of("new"), "tok-1");
        assertThat(retry.hlc()).isEqualTo(first.hlc());
    }

    @Test
    void copyRejectsIdenticalKeysAndMissingSource() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("k"), bytes("v"), null, Map.of(), null);

        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null))
                .isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> engine.renameCandy(CandyKey.of("absent"), CandyKey.of("x"), null))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void idempotencyTokenDedupesRetriedPut() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        CandyMetadata first = engine.putCandy(CandyKey.of("k"), bytes("payload"), null, Map.of(), "tok-1");
        CandyMetadata retry = engine.putCandy(CandyKey.of("k"), bytes("payload"), null, Map.of(), "tok-1");

        // Same HLC returned (no second write happened).
        assertThat(retry.hlc()).isEqualTo(first.hlc());
    }

    @Test
    void writeStallReturnsBusy() {
        CandyboxConfig stallConfig = CandyboxConfig.builder()
                .memtableFlushThresholdBytes(1) // every put flushes immediately
                .l0CompactionTrigger(1)
                .l0StallThreshold(2)
                .build();
        engine = BoxEngine.createNew(box, stallConfig, store, 1, new ManualClock(1000), 1L);

        engine.putCandy(CandyKey.of("k1"), bytes("a"), null, Map.of(), null); // L0 -> 1
        engine.putCandy(CandyKey.of("k2"), bytes("a"), null, Map.of(), null); // L0 -> 2
        assertThatThrownBy(() -> engine.putCandy(CandyKey.of("k3"), bytes("a"), null, Map.of(), null))
                .isInstanceOf(BusyException.class);
    }

    @Test
    void deleteRangeShadowsWindowAcrossLevelsAndSurvivesFlush() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        for (String k : new String[] {"a", "b", "c", "d"}) {
            engine.putCandy(CandyKey.of(k), bytes("x"), null, Map.of(), null);
        }
        engine.flush(); // all four live in an SSTable

        engine.deleteRange(CandyKey.of("b"), CandyKey.of("d")); // deletes b, c; d is exclusive

        assertThat(engine.getCandy(CandyKey.of("a"))).isEqualTo(bytes("x"));
        assertThat(engine.getCandy(CandyKey.of("d"))).isEqualTo(bytes("x"));
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("b")))
                .isInstanceOf(CandyNotFoundException.class);
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("c")))
                .isInstanceOf(CandyNotFoundException.class);
        assertThat(engine.listCandies(null, null, 100).entries())
                .extracting(e -> e.key().value()).containsExactly("a", "d");

        // Flush the range tombstone into an SSTable; the deletion must persist through the merge path.
        engine.flush();
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("b")))
                .isInstanceOf(CandyNotFoundException.class);
        assertThat(engine.getCandy(CandyKey.of("a"))).isEqualTo(bytes("x"));
        assertThat(engine.listCandies(null, null, 100).entries())
                .extracting(e -> e.key().value()).containsExactly("a", "d");
    }

    @Test
    void writeAfterDeleteRangeResurrectsKey() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);

        engine.deleteRange(CandyKey.of("k"), CandyKey.of("l")); // covers "k"
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("k")))
                .isInstanceOf(CandyNotFoundException.class);

        // A later PUT carries a higher HLC than the range tombstone, so the key comes back.
        engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void deleteRangeByPrefixDeletesOnlyThatPrefix() {
        engine = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("logs/1"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("logs/2"), bytes("x"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("logz"), bytes("x"), null, Map.of(), null); // just past "logs/"

        engine.deleteRangeByPrefix("logs/");
        assertThat(engine.listCandies(null, null, 100).entries())
                .extracting(e -> e.key().value()).containsExactly("logz");
    }

    @Test
    void deleteRangeSurvivesHandoverWithRegressedClock() {
        ManualClock clockA = new ManualClock(10_000);
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, clockA, 1L);
        ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        ownerA.deleteRange(CandyKey.of("k"), CandyKey.of("l")); // high-HLC range delete covering "k"
        long manifestLedgerId = ownerA.manifestLedgerId();
        ownerA.close();

        // New owner with a badly regressed wall clock must still observe the range delete's HLC.
        ManualClock clockB = new ManualClock(100);
        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, clockB, manifestLedgerId, 2L);
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("k")))
                .isInstanceOf(CandyNotFoundException.class);

        // A fresh write on B must out-rank the replayed range delete and resurrect the key.
        engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void handoverWithRegressedClockDoesNotLoseLatestWrite() {
        // Owner A runs with a wall clock far in the future.
        ManualClock clockA = new ManualClock(10_000);
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, clockA, 1L);
        CandyMetadata v1 = ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);

        long manifestLedgerId = ownerA.manifestLedgerId();

        // Owner B takes over with a badly regressed wall clock.
        ManualClock clockB = new ManualClock(100);
        // Owner B takes over with a strictly higher fencing token than A (1).
        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, clockB, manifestLedgerId, 2L);

        CandyMetadata v2 = engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);

        // Despite B's clock being far behind, its stamp must exceed A's, so v2 wins LWW.
        assertThat(v2.hlc().isAfter(v1.hlc())).isTrue();
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));

        // The old owner is fenced: its WAL and manifest were recover-opened.
        assertThatThrownBy(() -> ownerA.putCandy(CandyKey.of("k2"), bytes("zombie"), null, Map.of(), null))
                .isInstanceOf(FencedException.class);
    }

    @Test
    void handoverAfterFlushWithRegressedClockDoesNotLoseLatestWrite() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(10_000), 1L);
        CandyMetadata v1 = ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        ownerA.flush(); // the next owner sees an empty WAL
        long manifestLedgerId = ownerA.manifestLedgerId();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, new ManualClock(8_000),
                manifestLedgerId, 2L);
        CandyMetadata v2 = engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);

        assertThat(v2.hlc().isAfter(v1.hlc())).isTrue();
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void handoverAfterFlushedRangeDeleteWithRegressedClockDoesNotHideNewWrite() {
        ManualClock clockA = new ManualClock(5_000);
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1, clockA, 1L);
        ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        ownerA.flush();
        clockA.setTime(10_000);
        ownerA.deleteRange(CandyKey.of("a"), CandyKey.of("z"));
        ownerA.flush(); // this table holds only the range tombstone
        long manifestLedgerId = ownerA.manifestLedgerId();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, new ManualClock(8_000),
                manifestLedgerId, 2L);
        engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);

        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void highWaterHlcSurvivesRepeatedHandoversWithoutWrites() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(10_000), 1L);
        ownerA.putCandy(CandyKey.of("flushed"), bytes("v1"), null, Map.of(), null);
        ownerA.flush();
        ownerA.putCandy(CandyKey.of("unflushed"), bytes("v1"), null, Map.of(), null);

        // B takes over (replaying A's non-empty WAL), then crashes without writing anything.
        BoxEngine ownerB = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(9_000), ownerA.manifestLedgerId(), 2L);

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 3, new ManualClock(8_000),
                ownerB.manifestLedgerId(), 3L);
        engine.putCandy(CandyKey.of("flushed"), bytes("v2"), null, Map.of(), null);
        engine.putCandy(CandyKey.of("unflushed"), bytes("v2"), null, Map.of(), null);

        assertThat(engine.getCandy(CandyKey.of("flushed"))).isEqualTo(bytes("v2"));
        assertThat(engine.getCandy(CandyKey.of("unflushed"))).isEqualTo(bytes("v2"));
    }

    @Test
    void unflushedWritesSurviveTwoHandoversWithoutAFlush() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(1_000), 1L);
        ownerA.putCandy(CandyKey.of("logs/a"), bytes("old"), null, Map.of(), null);
        ownerA.flush();
        ownerA.deleteRangeByPrefix("logs/");
        ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);

        // B takes over and crashes before writing or flushing anything.
        BoxEngine ownerB = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(1_000), ownerA.manifestLedgerId(), 2L);

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 3, new ManualClock(1_000),
                ownerB.manifestLedgerId(), 3L);
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v1"));
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("logs/a")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void doubleHandoverWithRegressedClockDoesNotLoseLatestWrite() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(10_000), 1L);
        CandyMetadata v1 = ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);

        // B takes over (no writes); C's clock is behind A's, so it must rely on B's high-water.
        BoxEngine ownerB = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(9_000), ownerA.manifestLedgerId(), 2L);
        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 3, new ManualClock(8_000),
                ownerB.manifestLedgerId(), 3L);
        CandyMetadata v2 = engine.putCandy(CandyKey.of("k"), bytes("v2"), null, Map.of(), null);

        assertThat(v2.hlc().isAfter(v1.hlc())).isTrue();
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v2"));
    }

    @Test
    void recoveryFlushesANonEmptyReplayAndSupersedesThePriorWal() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(1_000), 1L);
        CandyMetadata v1 = ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        long priorManifest = ownerA.manifestLedgerId();
        long priorWal = ownerA.manifestState().walLedgerId();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, new ManualClock(1_000),
                priorManifest, 2L);

        ManifestState state = engine.manifestState();
        assertThat(state.tables()).singleElement().satisfies(t -> {
            assertThat(t.level()).isZero();
            assertThat(t.entryCount()).isEqualTo(1);
        });
        assertThat(state.walLedgerId()).isNotEqualTo(priorWal);
        assertThat(state.pendingDeletes()).containsKeys(priorManifest, priorWal);
        assertThat(state.maxHlc()).isGreaterThanOrEqualTo(v1.hlc());
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v1"));
    }

    @Test
    void recoveryWhosePointerNeverMovedIsRedoneFromTheSamePriorManifest() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(1_000), 1L);
        ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        long priorManifest = ownerA.manifestLedgerId();
        long priorWal = ownerA.manifestState().walLedgerId();

        // B commits its recovery flush but loses the pointer race, so the pointer still names A's.
        BoxEngine ownerB = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(1_000), priorManifest, 2L);
        long bTable = ownerB.manifestState().tables().get(0).ledgerId();
        ownerB.close();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 3, new ManualClock(1_000),
                priorManifest, 3L);
        ManifestState state = engine.manifestState();
        assertThat(state.tables()).singleElement()
                .satisfies(t -> assertThat(t.ledgerId()).isNotEqualTo(bTable));
        assertThat(state.pendingDeletes()).containsKeys(priorManifest, priorWal);
        assertThat(engine.getCandy(CandyKey.of("k"))).isEqualTo(bytes("v1"));
    }

    @Test
    void aReplayHoldingOnlyARangeDeleteIsFlushedAtRecovery() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(1_000), 1L);
        ownerA.putCandy(CandyKey.of("logs/a"), bytes("old"), null, Map.of(), null);
        ownerA.flush();
        ownerA.deleteRangeByPrefix("logs/"); // the WAL holds only this range tombstone

        BoxEngine ownerB = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(1_000), ownerA.manifestLedgerId(), 2L);
        assertThat(ownerB.manifestState().tables()).hasSize(2);

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 3, new ManualClock(1_000),
                ownerB.manifestLedgerId(), 3L);
        assertThatThrownBy(() -> engine.getCandy(CandyKey.of("logs/a")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void recoveryOfAnEmptyWalWritesNoTable() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(1_000), 1L);
        long priorWal = ownerA.manifestState().walLedgerId();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, new ManualClock(1_000),
                ownerA.manifestLedgerId(), 2L);

        assertThat(engine.manifestState().tables()).isEmpty();
        assertThat(engine.manifestState().pendingDeletes()).containsKey(priorWal);
    }

    @Test
    void recoveryRejectsAFlushedHighWaterFarAheadOfTheLocalClock() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(10_000_000), 1L);
        ownerA.putCandy(CandyKey.of("k"), bytes("v1"), null, Map.of(), null);
        ownerA.flush();
        long manifestLedgerId = ownerA.manifestLedgerId();

        assertThatThrownBy(() -> BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2,
                new ManualClock(1_000), manifestLedgerId, 2L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("my-box")
                .hasMessageContaining("manifest high-water");
    }
}
