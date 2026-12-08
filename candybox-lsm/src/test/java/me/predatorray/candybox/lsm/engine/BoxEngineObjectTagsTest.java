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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.ValidationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Object tags (#250): stored on every write path, kept or replaced on rewrite. */
class BoxEngineObjectTagsTest {

    private static final ObjectTags TAGS = new ObjectTags(Map.of("project", "candy", "empty", ""));
    private static final ObjectTags OTHER = new ObjectTags(Map.of("k", "v"));

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("tags-box");
    private final CandyboxConfig config = CandyboxConfig.builder().multipartMinPartBytes(1).build();
    private final ManualClock clock = new ManualClock(1000);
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

    private CandyMetadata put(BoxEngine e, String key, ObjectTags tags) {
        return e.putCandy(CandyKey.of(key), bytes("payload"), "text/plain", Map.of("m", "1"),
                ObjectHeaders.EMPTY, tags, null, ObjectAcl.NONE, CandyPrecondition.NONE);
    }

    private ObjectTags tagsOf(BoxEngine e, String key) {
        return e.headCandy(CandyKey.of(key)).tags();
    }

    private BoxEngine handover(BoxEngine previous, int nodeId, long fencingToken) {
        return BoxEngine.recover(box, config, store, nodeId, new ManualClock(5_000),
                previous.manifestLedgerId(), fencingToken);
    }

    @Test
    void putStoresTheTagsThroughFlushWalReplayAndHandover() {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, clock, 1L);
        put(owner, "flushed", TAGS);
        owner.flush();
        put(owner, "in-wal", OTHER);
        put(owner, "none", ObjectTags.EMPTY);

        engine = handover(owner, 2, 2L);
        assertThat(tagsOf(engine, "flushed")).isEqualTo(TAGS);
        assertThat(tagsOf(engine, "in-wal")).isEqualTo(OTHER);
        assertThat(tagsOf(engine, "none").isEmpty()).isTrue();
    }

    @Test
    void setCandyTagsKeepsTheEtagCreationTimeAndEverythingElse() {
        engine = BoxEngine.createNew(box, config, store, 1, clock, 1L);
        CandyMetadata written = put(engine, "k", TAGS);
        engine.setCandyAcl(CandyKey.of("k"), new ObjectAcl("User:alice", List.of()));
        clock.advance(60_000);

        CandyMetadata retagged = engine.setCandyTags(CandyKey.of("k"), OTHER);
        assertThat(retagged.tags()).isEqualTo(OTHER);
        assertThat(retagged.etag()).isEqualTo(written.etag());
        assertThat(retagged.createdAtMillis()).isEqualTo(written.createdAtMillis());
        assertThat(retagged.hlc()).isGreaterThan(written.hlc());
        assertThat(retagged.userMetadata()).isEqualTo(written.userMetadata());
        assertThat(engine.getCandyAcl(CandyKey.of("k")).owner()).isEqualTo("User:alice");
        assertThat(new String(engine.getCandy(CandyKey.of("k")), StandardCharsets.UTF_8))
                .isEqualTo("payload");

        engine.setCandyTags(CandyKey.of("k"), ObjectTags.EMPTY);
        assertThat(tagsOf(engine, "k").isEmpty()).isTrue();
        // An overwrite and a delete drop the tags with the object version.
        engine.setCandyTags(CandyKey.of("k"), TAGS);
        put(engine, "k", ObjectTags.EMPTY);
        assertThat(tagsOf(engine, "k").isEmpty()).isTrue();
        engine.deleteCandy(CandyKey.of("k"));
        assertThatThrownBy(() -> engine.setCandyTags(CandyKey.of("k"), TAGS))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void ownerRejectsTagSetsBeyondTheS3Limits() {
        engine = BoxEngine.createNew(box, config, store, 1, clock, 1L);
        put(engine, "k", ObjectTags.EMPTY);
        Map<String, String> eleven = new LinkedHashMap<>();
        for (int i = 0; i < 11; i++) {
            eleven.put("k" + i, "v");
        }
        for (ObjectTags bad : List.of(new ObjectTags(eleven),
                new ObjectTags(Map.of("k".repeat(129), "v")),
                new ObjectTags(Map.of("k", "v".repeat(257))),
                new ObjectTags(Map.of("", "v")),
                new ObjectTags(Map.of("k", "a\nb")))) {
            assertThatThrownBy(() -> engine.setCandyTags(CandyKey.of("k"), bad))
                    .isInstanceOf(ValidationException.class);
            assertThatThrownBy(() -> put(engine, "other", bad))
                    .isInstanceOf(ValidationException.class);
        }
        assertThat(tagsOf(engine, "k").isEmpty()).isTrue();
        assertThatThrownBy(() -> engine.headCandy(CandyKey.of("other")))
                .isInstanceOf(CandyNotFoundException.class);
    }

    @Test
    void multipartUploadKeepsItsTagsAcrossHandoverUntilComplete() {
        BoxEngine owner = BoxEngine.createNew(box, config, store, 1, clock, 1L);
        String uploadId = owner.createMultipartUpload(CandyKey.of("mp"), "text/plain", Map.of(),
                ObjectHeaders.EMPTY, TAGS);
        BoxEngine.PartUploadResult p1 = owner.uploadPart(uploadId, 1, bytes("hello "));

        // The successor reads the upload, tags included, from the (v10) manifest.
        engine = handover(owner, 2, 2L);
        assertThat(engine.multipartUpload(uploadId).tags()).isEqualTo(TAGS);
        BoxEngine.PartUploadResult p2 = engine.uploadPart(uploadId, 2, bytes("world"));
        CandyMetadata done = engine.completeMultipartUpload(uploadId, List.of(
                new BoxEngine.PartCompletion(1, p1.crc32c(), p1.md5Hex()),
                new BoxEngine.PartCompletion(2, p2.crc32c(), p2.md5Hex())), null);
        assertThat(done.tags()).isEqualTo(TAGS);
        assertThat(tagsOf(engine, "mp")).isEqualTo(TAGS);
    }

    @Test
    void copyRenameAclAndRelayKeepTheTagsAndTagReplacingCopiesReplaceThem() {
        engine = BoxEngine.createNew(box, config, store, 1, clock, 1L);
        put(engine, "src", TAGS);

        // A plain copy, a metadata-replacing copy, rename, ACL change and a relay keep the tags.
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("copy"), null);
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("meta"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, "text/html", Map.of("n", "2"),
                ObjectHeaders.EMPTY);
        engine.renameCandy(CandyKey.of("copy"), CandyKey.of("moved"), null);
        engine.setCandyAcl(CandyKey.of("moved"), new ObjectAcl("User:alice", List.of()));
        CandyLocator source = engine.resolveLocator(CandyKey.of("moved"));
        engine.zeroCopyPut(CandyKey.of("relayed"), source.parts(), source.contentType(),
                source.userMetadata(), 0, ObjectAcl.NONE, source.etag(), source.headers(),
                source.tags(), source.extensions(), null, CandyPrecondition.NONE);
        for (String key : List.of("meta", "moved", "relayed")) {
            assertThat(tagsOf(engine, key)).as(key).isEqualTo(TAGS);
        }

        // x-amz-tagging-directive REPLACE: with or without a metadata replacement.
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("retagged"), null, ObjectAcl.NONE,
                acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, null, null, null,
                OTHER);
        assertThat(tagsOf(engine, "retagged")).isEqualTo(OTHER);
        assertThat(engine.headCandy(CandyKey.of("retagged")).userMetadata())
                .isEqualTo(Map.of("m", "1"));
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("src"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.NONE, CandyPrecondition.NONE, null, Map.of(), null,
                ObjectTags.EMPTY);
        assertThat(tagsOf(engine, "src").isEmpty()).isTrue();
        // Replacing only the tags does not make a self-copy legal.
        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("meta"), CandyKey.of("meta"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE, CandyPrecondition.NONE, null,
                null, null, OTHER)).isInstanceOf(ValidationException.class);
    }
}
