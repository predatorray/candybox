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
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.CandyPrecondition.ContentTag;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.FencedException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Conditional writes (issue #242): the owner evaluates the precondition against the live version
 * under the write lock that commits the write, so a failed check writes nothing (no WAL record, no
 * Syrup bytes) and a fenced owner cannot commit even when its stale view passes the check.
 */
class BoxEngineConditionalWriteTest {

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final BoxName box = BoxName.of("cond-box");
    private final CandyKey key = CandyKey.of("k");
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

    /** The tag an S3 client would send: the stored MD5 ETag (every write here stores one). */
    private static ContentTag tag(CandyMetadata meta) {
        return meta.etag() != null ? ContentTag.of(meta.etag())
                : new ContentTag(meta.crc32c(), meta.partCount());
    }

    private void open() {
        engine = BoxEngine.createNew(box, CandyboxConfig.builder().multipartMinPartBytes(0).build(),
                store, 1, new ManualClock(1000), 1L);
    }

    private CandyMetadata put(CandyKey k, String value, CandyPrecondition precondition) {
        return engine.putCandy(k, new ByteArrayInputStream(bytes(value)), null, Map.of(), null,
                ObjectAcl.NONE, precondition);
    }

    @Test
    void ifNoneMatchStarCreatesOnlyWhenAbsentIncludingAfterTombstones() {
        open();
        put(key, "v1", CandyPrecondition.MUST_NOT_EXIST);
        int ledgers = store.listLedgers().size();
        long puts = engine.stats().puts();

        assertThatThrownBy(() -> put(key, "v2", CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class)
                .satisfies(e -> assertThat(((PreconditionFailedException) e).targetAbsent()).isFalse());
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v1"));
        assertThat(store.listLedgers()).hasSize(ledgers); // no Syrup was opened for v2
        assertThat(engine.stats().puts()).isEqualTo(puts);

        engine.deleteCandy(key); // a point tombstone makes the key absent again
        put(key, "v3", CandyPrecondition.MUST_NOT_EXIST);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v3"));

        engine.flush();
        engine.deleteRange(CandyKey.of("a"), CandyKey.of("z")); // so does a covering range delete
        put(key, "v4", CandyPrecondition.MUST_NOT_EXIST);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v4"));
    }

    @Test
    void ifMatchReplacesOnlyTheExpectedVersion() {
        open();
        CandyMetadata v1 = put(key, "v1", CandyPrecondition.NONE);
        CandyMetadata v2 = put(key, "v2", CandyPrecondition.ifMatch(tag(v1)));
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v2"));

        // A stale tag (the overwritten v1) no longer matches.
        assertThatThrownBy(() -> put(key, "v3", CandyPrecondition.ifMatch(tag(v1))))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v2"));

        put(key, "v3", CandyPrecondition.ifMatch(tag(v2)));
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v3"));

        // If-Match on a missing key reports the absence (S3 PutObject answers it with 404).
        assertThatThrownBy(() -> put(CandyKey.of("missing"), "x", CandyPrecondition.ifMatch(tag(v2))))
                .isInstanceOf(PreconditionFailedException.class)
                .satisfies(e -> assertThat(((PreconditionFailedException) e).targetAbsent()).isTrue());
    }

    @Test
    void conditionalDeleteNeverRemovesANewerWrite() {
        open();
        CandyMetadata v1 = put(key, "v1", CandyPrecondition.NONE);
        put(key, "v2", CandyPrecondition.NONE);
        long deletes = engine.stats().deletes();

        assertThatThrownBy(() -> engine.deleteCandy(key, CandyPrecondition.ifMatch(tag(v1))))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v2"));
        assertThat(engine.stats().deletes()).isEqualTo(deletes);

        CandyMetadata current = engine.headCandy(key);
        engine.deleteCandy(key, CandyPrecondition.ifMatch(tag(current)));
        assertThatThrownBy(() -> engine.getCandy(key)).isInstanceOf(CandyNotFoundException.class);

        // The same If-Match now targets a missing key.
        assertThatThrownBy(() -> engine.deleteCandy(key, CandyPrecondition.ifMatch(tag(current))))
                .isInstanceOf(PreconditionFailedException.class)
                .satisfies(e -> assertThat(((PreconditionFailedException) e).targetAbsent()).isTrue());
    }

    @Test
    void copyChecksDestinationAndSourcePreconditions() {
        open();
        CandyMetadata src = put(CandyKey.of("src"), "source", CandyPrecondition.NONE);
        put(CandyKey.of("dst"), "target", CandyPrecondition.NONE);

        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("src"), CandyKey.of("dst"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.MUST_NOT_EXIST, CandyPrecondition.NONE))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("target"));

        assertThatThrownBy(() -> engine.copyCandy(CandyKey.of("src"), CandyKey.of("dst"), null,
                ObjectAcl.NONE, acl -> { }, CandyPrecondition.NONE,
                CandyPrecondition.ifMatch(new ContentTag(src.crc32c() + 1, 1))))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("target"));

        CandyMetadata dst = engine.headCandy(CandyKey.of("dst"));
        engine.copyCandy(CandyKey.of("src"), CandyKey.of("dst"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.ifMatch(tag(dst)), CandyPrecondition.ifMatch(tag(src)));
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("source"));

        engine.copyCandy(CandyKey.of("src"), CandyKey.of("fresh"), null, ObjectAcl.NONE, acl -> { },
                CandyPrecondition.MUST_NOT_EXIST, CandyPrecondition.NONE);
        assertThat(engine.getCandy(CandyKey.of("fresh"))).isEqualTo(bytes("source"));
    }

    @Test
    void failedConditionalCompletionKeepsTheUploadOpen() {
        open();
        put(key, "existing", CandyPrecondition.NONE);
        String uploadId = engine.createMultipartUpload(key, null, Map.of());
        BoxEngine.PartUploadResult part = engine.uploadPart(uploadId, 1, bytes("part-1"));
        List<BoxEngine.PartCompletion> parts = List.of(new BoxEngine.PartCompletion(1, part.crc32c()));

        assertThatThrownBy(() -> engine.completeMultipartUpload(uploadId, parts, null,
                ObjectAcl.NONE, CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("existing"));
        assertThat(engine.multipartUpload(uploadId)).isNotNull();

        CandyMetadata current = engine.headCandy(key);
        engine.completeMultipartUpload(uploadId, parts, null, ObjectAcl.NONE,
                CandyPrecondition.ifMatch(tag(current)));
        assertThat(engine.getCandy(key)).isEqualTo(bytes("part-1"));
        assertThat(engine.multipartUpload(uploadId)).isNull();
    }

    @Test
    void sourcePreconditionsGuardPartCopyRangeReadsAndLocatorRelays() {
        open();
        CandyMetadata src = put(CandyKey.of("src"), "0123456789", CandyPrecondition.NONE);
        CandyPrecondition stale = CandyPrecondition.ifMatch(new ContentTag(src.crc32c() ^ 1, 1));
        CandyPrecondition current = CandyPrecondition.ifMatch(tag(src));
        String uploadId = engine.createMultipartUpload(CandyKey.of("dst"), null, Map.of());

        assertThatThrownBy(() -> engine.uploadPartCopy(uploadId, 1, CandyKey.of("src"), 0, 3, 0,
                acl -> { }, stale)).isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.multipartUpload(uploadId).parts()).isEmpty();
        assertThat(engine.uploadPartCopy(uploadId, 1, CandyKey.of("src"), 0, 3, 0, acl -> { },
                current).partLength()).isEqualTo(4);

        assertThatThrownBy(() -> engine.getCandyRange(CandyKey.of("src"), 0, 3,
                new ByteArrayOutputStream(), Long.MAX_VALUE, 0, acl -> { }, stale))
                .isInstanceOf(PreconditionFailedException.class);
        assertThatThrownBy(() -> engine.resolveLocator(CandyKey.of("src"), acl -> { }, stale))
                .isInstanceOf(PreconditionFailedException.class);
        CandyLocator relayed = engine.resolveLocator(CandyKey.of("src"), acl -> { }, current);
        assertThat(relayed.etagCrc32c()).isEqualTo(src.crc32c());
    }

    @Test
    void zeroCopyPutChecksTheDestination() {
        open();
        put(CandyKey.of("src"), "source", CandyPrecondition.NONE);
        put(CandyKey.of("dst"), "target", CandyPrecondition.NONE);
        CandyLocator source = engine.resolveLocator(CandyKey.of("src"));
        int ledgers = store.listLedgers().size();

        assertThatThrownBy(() -> engine.zeroCopyPut(CandyKey.of("dst"), source.parts(), null,
                Map.of(), 0, ObjectAcl.NONE, null, CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class);
        assertThat(engine.getCandy(CandyKey.of("dst"))).isEqualTo(bytes("target"));
        assertThat(store.listLedgers()).hasSize(ledgers);

        engine.zeroCopyPut(CandyKey.of("new"), source.parts(), null, Map.of(), 0, ObjectAcl.NONE,
                null, CandyPrecondition.MUST_NOT_EXIST);
        assertThat(engine.getCandy(CandyKey.of("new"))).isEqualTo(bytes("source"));
    }

    @Test
    void conditionsAreEvaluatedOnRecoveredStateAndAFencedOwnerCannotCommit() {
        BoxEngine ownerA = BoxEngine.createNew(box, CandyboxConfig.defaults(), store, 1,
                new ManualClock(10_000), 1L);
        CandyMetadata v1 = ownerA.putCandy(key, bytes("v1"), null, Map.of(), null);
        long manifest = ownerA.manifestLedgerId();

        engine = BoxEngine.recover(box, CandyboxConfig.defaults(), store, 2, new ManualClock(100),
                manifest, 2L);
        // The successor sees the replayed v1: create-only fails, If-Match on v1 succeeds.
        assertThatThrownBy(() -> put(key, "x", CandyPrecondition.MUST_NOT_EXIST))
                .isInstanceOf(PreconditionFailedException.class);
        put(key, "v2", CandyPrecondition.ifMatch(tag(v1)));

        // A's stale view still shows v1, so its check passes, but the fenced WAL rejects the write.
        assertThatThrownBy(() -> ownerA.putCandy(key, new ByteArrayInputStream(bytes("zombie")),
                null, Map.of(), null, ObjectAcl.NONE, CandyPrecondition.ifMatch(tag(v1))))
                .isInstanceOf(FencedException.class);
        assertThat(engine.getCandy(key)).isEqualTo(bytes("v2"));
    }
}
