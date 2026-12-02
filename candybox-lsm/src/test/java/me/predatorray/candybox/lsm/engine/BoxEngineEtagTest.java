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
                .parts(), null, Map.of(), 0, ObjectAcl.NONE, expected, List.of(), null).etag())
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
                put.etag(), List.of(unknown), null);
        engine.copyCandy(CandyKey.of("a"), CandyKey.of("b"), null);
        engine.renameCandy(CandyKey.of("b"), CandyKey.of("c"), null);
        engine.setCandyAcl(CandyKey.of("c"), new ObjectAcl("User:alice", List.of()));
        engine.flush();
        CandyLocator last = engine.resolveLocator(CandyKey.of("c"));
        assertThat(last.extensions()).containsExactly(unknown);
        assertThat(last.etag()).isEqualTo(put.etag());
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
