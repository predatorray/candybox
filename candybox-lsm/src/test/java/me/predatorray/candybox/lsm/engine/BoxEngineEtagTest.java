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
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.LocatorExtension;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.ValidationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The S3 ETag the engine stores with each object (locator v4) and each in-flight part (manifest v8). */
class BoxEngineEtagTest {

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("etag-box");
    private final CandyboxConfig config = CandyboxConfig.builder().multipartMinPartBytes(1).build();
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

    /** Hex MD5, computed independently of {@link ObjectEtag}. */
    private static String md5(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
    }

    /** AWS's multipart ETag digest: MD5 over the concatenated binary MD5s of the parts. */
    private static String md5OfMd5s(String... parts) throws Exception {
        MessageDigest outer = MessageDigest.getInstance("MD5");
        for (String p : parts) {
            outer.update(MessageDigest.getInstance("MD5").digest(bytes(p)));
        }
        return HexFormat.of().formatHex(outer.digest());
    }

    private BoxEngine handover(BoxEngine previous, int nodeId, long fencingToken) {
        return BoxEngine.recover(box, config, store, nodeId, new ManualClock(5_000),
                previous.manifestLedgerId(), fencingToken);
    }

    @Test
    void singlePutStoresTheBodyMd5ThroughFlushWalReplayAndHandover() throws Exception {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        CandyMetadata put = owner.putCandy(CandyKey.of("flushed"), bytes("hello"), null, Map.of(), null);
        ObjectEtag expected = new ObjectEtag(md5(bytes("hello")), 0);
        assertThat(put.etag()).isEqualTo(expected);
        assertThat(put.etag().render()).isEqualTo("5d41402abc4b2a76b9719d911017c592");
        owner.flush(); // through an SSTable
        owner.putCandy(CandyKey.of("in-wal"), bytes("world"), null, Map.of(), null); // WAL only

        engine = handover(owner, 2, 2L);
        assertThat(engine.headCandy(CandyKey.of("flushed")).etag()).isEqualTo(expected);
        assertThat(engine.headCandy(CandyKey.of("in-wal")).etag())
                .isEqualTo(new ObjectEtag(md5(bytes("world")), 0));
        assertThat(engine.listCandies("", null, 10).entries())
                .extracting(ListResult.ListEntry::etag)
                .containsExactly(expected, new ObjectEtag(md5(bytes("world")), 0));
    }

    @Test
    void multipartEtagIsMd5OfPartMd5sAndPartMd5sSurviveHandover() throws Exception {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        owner.putCandy(CandyKey.of("src"), bytes("xxcandyxx"), null, Map.of(), null);
        String uploadId = owner.createMultipartUpload(CandyKey.of("mp"), null, Map.of());
        BoxEngine.PartUploadResult p1 = owner.uploadPart(uploadId, 1, bytes("hello "));
        assertThat(p1.md5Hex()).isEqualTo(md5(bytes("hello ")));

        // The successor recovers the part's MD5 from the manifest.
        engine = handover(owner, 2, 2L);
        assertThat(engine.multipartUpload(uploadId).parts().get(1).md5Hex()).isEqualTo(p1.md5Hex());
        // UploadPartCopy rewrites the bytes, so its part gets the MD5 of the copied slice.
        BoxEngine.PartUploadResult p2 = engine.uploadPartCopy(uploadId, 2, CandyKey.of("src"), 2, 6);
        assertThat(p2.md5Hex()).isEqualTo(md5(bytes("candy")));

        CandyMetadata done = engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex()),
                new BoxEngine.PartCompletion(2, p2.crc32c(), p2.md5Hex())), null);
        ObjectEtag expected = new ObjectEtag(md5OfMd5s("hello ", "candy"), 2);
        assertThat(done.etag()).isEqualTo(expected);
        assertThat(engine.headCandy(CandyKey.of("mp")).etag()).isEqualTo(expected);

        // A zero-copy copy, a rename and a metadata-only ACL change keep the stored ETag.
        assertThat(engine.copyCandy(CandyKey.of("mp"), CandyKey.of("copy"), null).etag())
                .isEqualTo(expected);
        assertThat(engine.renameCandy(CandyKey.of("copy"), CandyKey.of("moved"), null).etag())
                .isEqualTo(expected);
        assertThat(engine.setCandyAcl(CandyKey.of("moved"), new ObjectAcl("User:alice", List.of()))
                .etag()).isEqualTo(expected);
        assertThat(engine.zeroCopyPut(CandyKey.of("relayed"), engine.resolveLocator(CandyKey.of("mp"))
                .parts(), null, Map.of(), 0, ObjectAcl.NONE, expected, null, null, List.of(), null, null).etag())
                .isEqualTo(expected);
        engine.flush();
        assertThat(engine.headCandy(CandyKey.of("moved")).etag()).isEqualTo(expected);
    }

    @Test
    void aOnePartUploadKeepsTheMinusOneSuffix() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("one"), null, Map.of());
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("meow"));
        CandyMetadata done = engine.completeMultipartUpload(uploadId,
                List.of(new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex())), null);
        assertThat(done.partCount()).isEqualTo(1);
        assertThat(done.etag().render()).isEqualTo(md5OfMd5s("meow") + "-1");
    }

    @Test
    void completionMatchesTheRecordedMd5OrACrcFormEtag() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, Map.of());
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("payload"));
        String crcForm = String.format("%032x", p1.crc32c() & 0xffffffffL);

        // A different MD5 is rejected, even when its low 32 bits happen to equal the CRC32C.
        String wrong = md5(bytes("other")).substring(0, 24) + crcForm.substring(24);
        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId,
                List.of(new BoxEngine.PartCompletion(1, p1.crc32c(), wrong)), null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("ETag does not match");
        // A CRC-form ETag with the wrong CRC is rejected too.
        String badCrc = String.format("%032x", (p1.crc32c() ^ 1) & 0xffffffffL);
        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId,
                List.of(new BoxEngine.PartCompletion(1, p1.crc32c() ^ 1, badCrc)), null))
                .isInstanceOf(ValidationException.class);
        assertThat(engine.multipartUpload(uploadId)).isNotNull();

        // A CRC-form ETag (from a gateway that predates MD5 ETags) still names the part, and the
        // object still gets the MD5 multipart ETag from the recorded part MD5.
        CandyMetadata done = engine.completeMultipartUpload(uploadId,
                List.of(new BoxEngine.PartCompletion(1, p1.crc32c(), crcForm)), null);
        assertThat(done.etag()).isEqualTo(new ObjectEtag(md5OfMd5s("payload"), 1));
    }

    @Test
    void aStatedPartCrc32cIsCheckedAgainstTheRecordedPartUnderTheLock() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, Map.of());
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("payload"));
        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex(), p1.crc32c() ^ 1)), null))
                .isInstanceOf(ValidationException.class).hasMessageStartingWith("InvalidPart");
        assertThat(engine.multipartUpload(uploadId)).isNotNull();
        assertThat(engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex(), p1.crc32c())), null)
                .etag()).isEqualTo(new ObjectEtag(md5OfMd5s("payload"), 1));
    }

    @Test
    void preservedExtensionFieldsFollowCopyRenameAclAndRelay() {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("src"), bytes("abc"), null, Map.of(), null);
        // Stand in for a field a newer writer added (and this build cannot produce itself).
        LocatorExtension unknown = new LocatorExtension(9, new byte[] {7});
        CandyLocator put = engine.resolveLocator(CandyKey.of("src"));
        engine.zeroCopyPut(CandyKey.of("a"), put.parts(), null, Map.of(), 0, ObjectAcl.NONE,
                put.etag(), null, null, List.of(unknown), null, null);
        engine.copyCandy(CandyKey.of("a"), CandyKey.of("b"), null);
        engine.renameCandy(CandyKey.of("b"), CandyKey.of("c"), null);
        engine.setCandyAcl(CandyKey.of("c"), new ObjectAcl("User:alice", List.of()));
        engine.flush();
        CandyLocator last = engine.resolveLocator(CandyKey.of("c"));
        assertThat(last.extensions()).containsExactly(unknown);
        assertThat(last.etag()).isEqualTo(put.etag());
    }

    @Test
    void metadataReplacingCopiesKeepTheStoredEtagAndExtensions() {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        engine.putCandy(CandyKey.of("src"), bytes("abc"), "text/plain", Map.of("a", "1"), null);
        LocatorExtension unknown = new LocatorExtension(9, new byte[] {7});
        CandyLocator put = engine.resolveLocator(CandyKey.of("src"));
        engine.zeroCopyPut(CandyKey.of("k"), put.parts(), "text/plain", Map.of("a", "1"), 0,
                ObjectAcl.NONE, put.etag(), null, null, List.of(unknown), null, null);

        // In place, then to another key: the content is unchanged, so are the ETag and extensions.
        engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, "text/html", Map.of("b", "2"));
        engine.copyCandy(CandyKey.of("k"), CandyKey.of("other"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, "image/png", Map.of("c", "3"));
        engine.flush();

        for (String key : List.of("k", "other")) {
            CandyLocator copied = engine.resolveLocator(CandyKey.of(key));
            assertThat(copied.etag()).as(key).isEqualTo(put.etag());
            assertThat(copied.extensions()).as(key).containsExactly(unknown);
        }
        assertThat(engine.headCandy(CandyKey.of("k")).contentType()).isEqualTo("text/html");
        assertThat(engine.headCandy(CandyKey.of("other")).userMetadata()).isEqualTo(Map.of("c", "3"));
        assertThat(engine.headCandy(CandyKey.of("k")).etag()).isEqualTo(put.etag());
    }

    private static CandyPrecondition ifMatch(CandyPrecondition.ContentTag tag) {
        return CandyPrecondition.ifMatch(tag);
    }

    private static CandyPrecondition ifNoneMatch(CandyPrecondition.ContentTag tag) {
        return new CandyPrecondition(null, CandyPrecondition.EntityTags.of(tag),
                CandyPrecondition.NO_DATE, CandyPrecondition.NO_DATE);
    }

    private CandyMetadata conditionalPut(String key, String body, CandyPrecondition precondition) {
        return engine.putCandy(CandyKey.of(key), new java.io.ByteArrayInputStream(bytes(body)), null,
                Map.of(), null, ObjectAcl.NONE, precondition);
    }

    @Test
    void conditionalWritesCompareMd5TagsAgainstTheStoredEtag() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        CandyMetadata v1 = conditionalPut("k", "v1", CandyPrecondition.NONE);
        CandyPrecondition.ContentTag v1Tag = CandyPrecondition.ContentTag.of(v1.etag());
        assertThat(v1Tag).isEqualTo(CandyPrecondition.ContentTag.md5(md5(bytes("v1")), 0));

        // If-Match with the PUT's MD5 ETag succeeds; a stale one or the CRC form of the same object
        // (a different kind) fails.
        CandyMetadata v2 = conditionalPut("k", "v2", ifMatch(v1Tag));
        assertThatThrownBy(() -> conditionalPut("k", "v3", ifMatch(v1Tag)))
                .isInstanceOf(PreconditionFailedException.class);
        assertThatThrownBy(() -> conditionalPut("k", "v3", ifMatch(
                new CandyPrecondition.ContentTag(v2.crc32c(), 1))))
                .isInstanceOf(PreconditionFailedException.class);
        // If-None-Match with the current ETag fails; with an older one it succeeds.
        CandyPrecondition.ContentTag v2Tag = CandyPrecondition.ContentTag.of(v2.etag());
        assertThatThrownBy(() -> conditionalPut("k", "v3", ifNoneMatch(v2Tag)))
                .isInstanceOf(PreconditionFailedException.class);
        conditionalPut("k", "v3", ifNoneMatch(v1Tag));
        // A single-PUT MD5 never matches the "-1" multipart form of the same digest.
        CandyMetadata v3 = engine.headCandy(CandyKey.of("k"));
        assertThatThrownBy(() -> engine.deleteCandy(CandyKey.of("k"), ifMatch(
                CandyPrecondition.ContentTag.md5(v3.etag().md5Hex(), 1))))
                .isInstanceOf(PreconditionFailedException.class);
        engine.deleteCandy(CandyKey.of("k"), ifMatch(CandyPrecondition.ContentTag.of(v3.etag())));
    }

    @Test
    void conditionalWritesMatchMultipartEtagsIncludingMinusOne() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        for (int parts : new int[] {1, 2}) {
            String key = "mp" + parts;
            String uploadId = engine.createMultipartUpload(CandyKey.of(key), null, Map.of());
            List<BoxEngine.PartCompletion> done = new java.util.ArrayList<>();
            for (int n = 1; n <= parts; n++) {
                BoxEngine.PartUploadResult r = engine.uploadPart(uploadId, n, bytes("part" + n));
                done.add(new BoxEngine.PartCompletion(n, r.crc32c(), r.md5Hex()));
            }
            ObjectEtag etag = engine.completeMultipartUpload(uploadId, done, null).etag();
            assertThat(etag.multipartCount()).isEqualTo(parts);
            // The same digest with another count, or without "-N", is a different ETag.
            assertThatThrownBy(() -> engine.deleteCandy(CandyKey.of(key), ifMatch(
                    CandyPrecondition.ContentTag.md5(etag.md5Hex(), 0))))
                    .isInstanceOf(PreconditionFailedException.class);
            assertThatThrownBy(() -> engine.deleteCandy(CandyKey.of(key), ifMatch(
                    CandyPrecondition.ContentTag.md5(etag.md5Hex(), parts + 1))))
                    .isInstanceOf(PreconditionFailedException.class);
            engine.deleteCandy(CandyKey.of(key), ifMatch(CandyPrecondition.ContentTag.of(etag)));
        }
    }

    @Test
    void aLegacyObjectWithoutAStoredEtagMatchesOnlyItsCrcTag() {
        // A locator written before ETags were stored (format v3) has no ETag.
        CandyLocator legacy = CandyLocator.singlePart(new Hlc(1, 0, 1), 3, 1024, null, Map.of(),
                0x1234, 1000L, List.of(new SegmentRef(1, 0, 0)));
        CandyPrecondition.ifMatch(new CandyPrecondition.ContentTag(0x1234, 1)).check(legacy);
        assertThatThrownBy(() -> CandyPrecondition.ifMatch(
                CandyPrecondition.ContentTag.md5("00000000000000000000000000001234", 0)).check(legacy))
                .isInstanceOf(PreconditionFailedException.class);
        assertThatThrownBy(() -> ifNoneMatch(new CandyPrecondition.ContentTag(0x1234, 1))
                .check(legacy)).isInstanceOf(PreconditionFailedException.class);
        ifNoneMatch(CandyPrecondition.ContentTag.md5("900150983cd24fb0d6963f7d28e17f72", 0))
                .check(legacy);
    }

    @Test
    void aBareCrcCompletionFromAnOlderClientStillWorks() throws Exception {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        String uploadId = engine.createMultipartUpload(CandyKey.of("k"), null, Map.of());
        BoxEngine.PartUploadResult p1 = engine.uploadPart(uploadId, 1, bytes("payload"));
        CandyMetadata done = engine.completeMultipartUpload(uploadId,
                List.of(new BoxEngine.PartCompletion(1, p1.crc32c())), null);
        assertThat(done.etag()).isEqualTo(new ObjectEtag(md5OfMd5s("payload"), 1));
    }
}
