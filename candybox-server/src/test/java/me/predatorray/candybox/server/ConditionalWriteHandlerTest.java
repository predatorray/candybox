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
package me.predatorray.candybox.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.CandyPrecondition.ContentTag;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.coordination.CandyboxKeys;
import me.predatorray.candybox.coordination.fake.InMemoryCoordinationService;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.MessageCodec;
import me.predatorray.candybox.protocol.transport.RequestHandler;
import org.junit.jupiter.api.Test;

/**
 * Conditional writes through the node's request handler (issue #242): the owner evaluates each
 * precondition and answers a failure with a typed {@code PreconditionFailedException} error that
 * tells an absent target from a mismatch, and a cross-partition copy checks the source on the
 * source owner and the destination on the destination owner.
 */
class ConditionalWriteHandlerTest {

    private static final MessageCodec CODEC = new MessageCodec();
    private static final String BOX = "cond-box";
    private static final int PARTITIONS = 4;

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String keyIn(int partition, String tag) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = tag + "-" + i;
            if (Partitioning.partitionOf(candidate, PARTITIONS) == partition) {
                return candidate;
            }
        }
        throw new AssertionError("no key for partition " + partition);
    }

    private static Message call(RequestHandler handler, Message request) {
        return CODEC.decode(handler.handle(CODEC.encode(request)));
    }

    private static void assertPreconditionFailed(Message response, boolean absent) {
        assertThat(response).isInstanceOf(Message.ErrorResponse.class);
        Message.ErrorResponse error = (Message.ErrorResponse) response;
        assertThat(error.errorType()).isEqualTo(PreconditionFailedException.class.getSimpleName());
        assertThat(error.message()).startsWith(absent ? PreconditionFailedException.ABSENT
                : PreconditionFailedException.MISMATCH);
    }

    private static Message put(RequestHandler h, String key, String value, CandyPrecondition p) {
        return call(h, new Message.PutCandyRequest(BOX, key, null, Map.of(), null, bytes(value),
                null, List.of(), p));
    }

    private static Message.HeadCandyResponse head(RequestHandler h, String key) {
        return (Message.HeadCandyResponse) call(h, new Message.HeadCandyRequest(BOX, key));
    }

    /** The tag an S3 client would send: the stored MD5 ETag, else the CRC32C content tag. */
    private static ContentTag tag(Message.HeadCandyResponse head) {
        return head.etag() != null ? ContentTag.of(head.etag())
                : new ContentTag(head.crc32c(), head.partCount());
    }

    private static CandyboxNode node(InMemoryCoordinationService coordination) {
        return new CandyboxNode(1, CandyboxConfig.builder().multipartMinPartBytes(0).build(),
                new InMemoryLedgerStore(), coordination, new ManualClock(1000));
    }

    @Test
    void putDeleteAndCompleteAnswerTypedPreconditionFailures() {
        try (CandyboxNode node = node(new InMemoryCoordinationService())) {
            node.createBox(BoxName.of(BOX), PARTITIONS);
            RequestHandler h = node.requestHandler();

            assertThat(put(h, "k", "v1", CandyPrecondition.MUST_NOT_EXIST))
                    .isInstanceOf(Message.OkResponse.class);
            assertPreconditionFailed(put(h, "k", "v2", CandyPrecondition.MUST_NOT_EXIST), false);
            assertPreconditionFailed(put(h, "absent", "v", CandyPrecondition.ifMatch(tag(head(h, "k")))),
                    true);

            ContentTag v1 = tag(head(h, "k"));
            assertThat(put(h, "k", "v2", CandyPrecondition.ifMatch(v1)))
                    .isInstanceOf(Message.OkResponse.class);
            assertPreconditionFailed(call(h, new Message.DeleteCandyRequest(BOX, "k",
                    CandyPrecondition.ifMatch(v1))), false);
            assertThat(call(h, new Message.GetCandyRequest(BOX, "k")))
                    .isInstanceOf(Message.CandyDataResponse.class);

            String uploadId = ((Message.CreateMultipartUploadResponse) call(h,
                    new Message.CreateMultipartUploadRequest(BOX, "k", null, Map.of()))).uploadId();
            int crc = ((Message.UploadPartResponse) call(h, new Message.UploadPartRequest(BOX, "k",
                    uploadId, 1, bytes("part")))).crc32c();
            List<Message.CompletedPart> parts = List.of(new Message.CompletedPart(1, crc));
            assertPreconditionFailed(call(h, new Message.CompleteMultipartUploadRequest(BOX, "k",
                    uploadId, parts, null, null, List.of(), CandyPrecondition.MUST_NOT_EXIST)), false);
            assertThat(call(h, new Message.CompleteMultipartUploadRequest(BOX, "k", uploadId, parts,
                    null, null, List.of(), CandyPrecondition.ifMatch(tag(head(h, "k"))))))
                    .isInstanceOf(Message.HeadCandyResponse.class);
        }
    }

    @Test
    void samePartitionCopyChecksSourceAndDestination() {
        try (CandyboxNode node = node(new InMemoryCoordinationService())) {
            node.createBox(BoxName.of(BOX), PARTITIONS);
            RequestHandler h = node.requestHandler();
            String src = keyIn(0, "src");
            String dst = keyIn(0, "dst");
            put(h, src, "source", CandyPrecondition.NONE);
            put(h, dst, "target", CandyPrecondition.NONE);
            ContentTag srcTag = tag(head(h, src));
            int srcCrc = head(h, src).crc32c();

            assertPreconditionFailed(call(h, new Message.CopyCandyRequest(BOX, src, dst, null, null,
                    List.of(), CandyPrecondition.MUST_NOT_EXIST, CandyPrecondition.NONE)), false);
            assertPreconditionFailed(call(h, new Message.CopyCandyRequest(BOX, src, dst, null, null,
                    List.of(), CandyPrecondition.NONE, new CandyPrecondition(null,
                            CandyPrecondition.EntityTags.of(srcTag), CandyPrecondition.NO_DATE,
                            CandyPrecondition.NO_DATE))), false);
            assertThat(head(h, dst).crc32c()).isNotEqualTo(srcCrc);

            assertThat(call(h, new Message.CopyCandyRequest(BOX, src, dst, null, null, List.of(),
                    CandyPrecondition.ifMatch(tag(head(h, dst))), CandyPrecondition.ifMatch(srcTag))))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(head(h, dst).crc32c()).isEqualTo(srcCrc);
            assertThat(tag(head(h, dst))).isEqualTo(srcTag);
        }
    }

    @Test
    void crossPartitionCopyChecksSourceOnRelayAndDestinationOnCommitThenReleasesTheRelay() {
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        try (CandyboxNode node = node(coordination)) {
            node.createBox(BoxName.of(BOX), PARTITIONS);
            RequestHandler h = node.requestHandler();
            String src = keyIn(0, "src");
            String dst = keyIn(1, "dst");
            put(h, src, "source", CandyPrecondition.NONE);
            put(h, dst, "target", CandyPrecondition.NONE);
            ContentTag srcTag = tag(head(h, src));
            int srcCrc = head(h, src).crc32c();

            // Source precondition: checked by the source owner on the version it would relay.
            assertPreconditionFailed(call(h, new Message.GetCandyLocatorRequest(BOX, src,
                    CandyPrecondition.ifMatch(ContentTag.md5(
                            "00112233445566778899aabbccddeeff", 0)))), false);

            // Destination precondition: checked by the destination owner at commit.
            var relay = (Message.CandyLocatorResponse) call(h,
                    new Message.GetCandyLocatorRequest(BOX, src, CandyPrecondition.ifMatch(srcTag)));
            String relayKey = CandyboxKeys.locatorRelayKey(BOX, 0, relay.relayToken());
            assertThat(coordination.get(relayKey)).isPresent();
            assertPreconditionFailed(call(h, new Message.ZeroCopyPutRequest(BOX, dst, 0,
                    relay.relayToken(), null, List.of(), null, CandyPrecondition.MUST_NOT_EXIST)), false);
            assertThat(head(h, dst).crc32c()).isNotEqualTo(srcCrc);
            // Nothing was appended, so the claimed relay (and its pins) is released at once.
            assertThat(coordination.get(relayKey)).isEmpty();

            var retry = (Message.CandyLocatorResponse) call(h,
                    new Message.GetCandyLocatorRequest(BOX, src));
            assertThat(call(h, new Message.ZeroCopyPutRequest(BOX, dst, 0, retry.relayToken(), null,
                    List.of(), null, CandyPrecondition.ifMatch(tag(head(h, dst))))))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(head(h, dst).crc32c()).isEqualTo(srcCrc);
            assertThat(tag(head(h, dst))).isEqualTo(srcTag);
        }
    }

    @Test
    void aRenameRelayIsNeverClaimedByAConditionalPut() {
        try (CandyboxNode node = node(new InMemoryCoordinationService())) {
            node.createBox(BoxName.of(BOX), PARTITIONS);
            RequestHandler h = node.requestHandler();
            String src = keyIn(0, "src");
            String dst = keyIn(1, "dst");
            put(h, src, "source", CandyPrecondition.NONE);
            var prepared = (Message.CandyLocatorResponse) call(h,
                    new Message.PrepareRenameRequest(BOX, src, dst, 1, "rename-token"));

            Message rejected = call(h, new Message.ZeroCopyPutRequest(BOX, dst, 0,
                    prepared.relayToken(), null, List.of(), "rename-token",
                    CandyPrecondition.MUST_NOT_EXIST));
            assertThat(rejected).isInstanceOf(Message.ErrorResponse.class);
            assertThat(((Message.ErrorResponse) rejected).message())
                    .contains("cannot carry a precondition");

            // The relay was not claimed, so the unconditional rename step still completes.
            assertThat(call(h, new Message.ZeroCopyPutRequest(BOX, dst, 0, prepared.relayToken(),
                    null, List.of(), "rename-token"))).isInstanceOf(Message.HeadCandyResponse.class);
        }
    }
}
