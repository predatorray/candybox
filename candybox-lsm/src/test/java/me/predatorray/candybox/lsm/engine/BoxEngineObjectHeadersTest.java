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
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.LocatorExtension;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.LimitExceededException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The standard object headers (#244): stored on every write path, kept or replaced on rewrite. */
class BoxEngineObjectHeadersTest {

    private static final ObjectHeaders HEADERS = new ObjectHeaders(Map.of(
            ObjectHeaders.CACHE_CONTROL, "max-age=3600",
            ObjectHeaders.CONTENT_DISPOSITION, "attachment; filename=\"a b.txt\"",
            ObjectHeaders.CONTENT_ENCODING, "gzip",
            ObjectHeaders.CONTENT_LANGUAGE, "en-US",
            ObjectHeaders.EXPIRES, "Thu, 01 Dec 2033 16:00:00 GMT"));
    private static final ObjectHeaders OTHER = new ObjectHeaders(Map.of(
            ObjectHeaders.CONTENT_LANGUAGE, "de"));

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("headers-box");
    private final CandyboxConfig config = CandyboxConfig.builder().multipartMinPartBytes(1).build();
    private BoxEngine engine;

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
        store.close();
    }

    private static ByteArrayInputStream bytes(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }

    private void put(BoxEngine e, String key, ObjectHeaders headers) {
        e.putCandy(CandyKey.of(key), bytes("payload"), "text/plain", Map.of("m", "1"), headers,
                null, ObjectAcl.NONE, CandyPrecondition.NONE);
    }

    private BoxEngine handover(BoxEngine previous, int nodeId, long fencingToken) {
        return BoxEngine.recover(box, config, store, nodeId, new ManualClock(5_000),
                previous.manifestLedgerId(), fencingToken);
    }

    @Test
    void putStoresTheHeadersThroughFlushWalReplayAndHandover() {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        put(owner, "flushed", HEADERS);
        assertThat(owner.headCandy(CandyKey.of("flushed")).headers()).isEqualTo(HEADERS);
        owner.flush();
        put(owner, "in-wal", OTHER);
        put(owner, "none", ObjectHeaders.EMPTY);

        engine = handover(owner, 2, 2L);
        assertThat(engine.headCandy(CandyKey.of("flushed")).headers()).isEqualTo(HEADERS);
        assertThat(engine.headCandy(CandyKey.of("in-wal")).headers()).isEqualTo(OTHER);
        assertThat(engine.headCandy(CandyKey.of("none")).headers()).isEqualTo(ObjectHeaders.EMPTY);
    }

    @Test
    void multipartUploadKeepsItsHeadersAcrossHandoverUntilComplete() {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        String uploadId = owner.createMultipartUpload(CandyKey.of("mp"), "text/plain", Map.of(),
                HEADERS);
        BoxEngine.PartUploadResult p1 = owner.uploadPart(uploadId, 1, bytes("hello "));

        // The successor reads the upload, headers included, from the (v9) manifest.
        engine = handover(owner, 2, 2L);
        assertThat(engine.multipartUpload(uploadId).headers()).isEqualTo(HEADERS);
        BoxEngine.PartUploadResult p2 = engine.uploadPart(uploadId, 2, bytes("world"));
        CandyMetadata done = engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex()),
                new BoxEngine.PartCompletion(2, p2.crc32c(), p2.md5Hex())), null);
        assertThat(done.headers()).isEqualTo(HEADERS);
        assertThat(engine.headCandy(CandyKey.of("mp")).headers()).isEqualTo(HEADERS);
    }

    @Test
    void copyRenameAclAndRelayKeepTheHeadersAndReplacingCopiesReplaceThem() {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        put(engine, "src", HEADERS);

        // COPY directive, rename, ACL change and a cross-partition relay keep the headers.
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("copy"), null);
        engine.renameCandy(CandyKey.of("copy"), CandyKey.of("moved"), null);
        engine.setCandyAcl(CandyKey.of("moved"), new ObjectAcl("User:alice", List.of()));
        CandyLocator source = engine.resolveLocator(CandyKey.of("moved"));
        engine.zeroCopyPut(CandyKey.of("relayed"), source.parts(), source.contentType(),
                source.userMetadata(), 0, ObjectAcl.NONE, source.etag(), source.headers(), source.tags(),
                source.extensions(), null, CandyPrecondition.NONE);
        for (String key : List.of("src", "moved", "relayed")) {
            assertThat(engine.headCandy(CandyKey.of(key)).headers()).as(key).isEqualTo(HEADERS);
        }

        // REPLACE: in place and to another key, the request's headers (or none) win.
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("src"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, "text/html", Map.of(), OTHER);
        engine.copyCandy(CandyKey.of("moved"), CandyKey.of("cleared"), null, ObjectAcl.NONE,
                acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, "text/html", Map.of());
        // A plain copy (null user metadata) ignores the headers argument and keeps the source's.
        engine.copyCandy(CandyKey.of("moved"), CandyKey.of("plain"), null, ObjectAcl.NONE,
                acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, null, null, OTHER);
        engine.flush();
        assertThat(engine.headCandy(CandyKey.of("src")).headers()).isEqualTo(OTHER);
        assertThat(engine.headCandy(CandyKey.of("cleared")).headers()).isEqualTo(ObjectHeaders.EMPTY);
        assertThat(engine.headCandy(CandyKey.of("plain")).headers()).isEqualTo(HEADERS);
    }

    @Test
    void replacingHeadersKeepsUnknownExtensionFields() {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        put(engine, "src", HEADERS);
        LocatorExtension unknown = new LocatorExtension(9, new byte[] {7});
        CandyLocator put = engine.resolveLocator(CandyKey.of("src"));
        engine.zeroCopyPut(CandyKey.of("k"), put.parts(), null, Map.of(), 0, ObjectAcl.NONE,
                put.etag(), put.headers(), put.tags(), List.of(unknown), null, CandyPrecondition.NONE);
        engine.copyCandy(CandyKey.of("k"), CandyKey.of("k"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, null, Map.of(), OTHER);
        CandyLocator replaced = engine.resolveLocator(CandyKey.of("k"));
        assertThat(replaced.headers()).isEqualTo(OTHER);
        assertThat(replaced.extensions()).containsExactly(unknown);
        assertThat(replaced.etag()).isEqualTo(put.etag());
    }

    @Test
    void oversizedHeadersAreRejectedBeforeAnyWrite() {
        engine = BoxEngine.createNew(box, config, store, 1, new ManualClock(1000), 1L);
        ObjectHeaders huge = new ObjectHeaders(Map.of(ObjectHeaders.CONTENT_DISPOSITION,
                "x".repeat(ObjectHeaders.MAX_BYTES)));
        assertThatThrownBy(() -> put(engine, "k", huge)).isInstanceOf(LimitExceededException.class);
        assertThatThrownBy(() -> engine.createMultipartUpload(CandyKey.of("k"), null, Map.of(), huge))
                .isInstanceOf(LimitExceededException.class);
        put(engine, "src", ObjectHeaders.EMPTY);
        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("src"), CandyKey.of("src"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, null,
                Map.of(), huge)).isInstanceOf(LimitExceededException.class);
        assertThat(engine.listCandies("", null, 10).entries()).hasSize(1);
    }
}
