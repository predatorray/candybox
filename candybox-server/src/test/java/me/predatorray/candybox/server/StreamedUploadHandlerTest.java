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

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.fake.InMemoryCoordinationService;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.MessageCodec;
import me.predatorray.candybox.protocol.transport.ConnectionContext;
import me.predatorray.candybox.protocol.transport.RequestHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Streamed uploads (#248) through the node's request handler. */
class StreamedUploadHandlerTest {

    private static final MessageCodec CODEC = new MessageCodec();
    private static final String BOX = "stream-box";

    private final ManualClock clock = new ManualClock(1_000);
    private final CandyboxNode node = new CandyboxNode(1,
            CandyboxConfig.builder().multipartMinPartBytes(0).build(), new InMemoryLedgerStore(),
            new InMemoryCoordinationService(), clock);
    private final RequestHandler handler = node.requestHandler();

    StreamedUploadHandlerTest() {
        node.createBox(BoxName.of(BOX), 4);
    }

    @AfterEach
    void tearDown() {
        node.close();
    }

    private Message call(Message request) {
        return CODEC.decode(handler.handle(CODEC.encode(request)));
    }

    private Message callAs(Principal principal, Message request) {
        ConnectionContext context = new ConnectionContext();
        context.authenticated(principal);
        return CODEC.decode(handler.handle(context, CODEC.encode(request)));
    }

    private static byte[] random(int n) {
        byte[] b = new byte[n];
        new Random(n).nextBytes(b);
        return b;
    }

    private String begin(Message.StreamBeginRequest request) {
        Message response = call(request);
        assertThat(response).isInstanceOf(Message.StreamBeginResponse.class);
        return ((Message.StreamBeginResponse) response).streamId();
    }

    /** Appends {@code data} in slices of {@code slice} bytes; returns the bytes sent. */
    private long append(String key, String id, byte[] data, int slice) {
        long offset = 0;
        for (int pos = 0; pos < data.length; pos += slice) {
            byte[] piece = Arrays.copyOfRange(data, pos, Math.min(data.length, pos + slice));
            assertThat(call(new Message.StreamAppendRequest(BOX, key, id, offset, piece)))
                    .isInstanceOf(Message.OkResponse.class);
            offset += piece.length;
        }
        return offset;
    }

    private static void assertUnknownStream(Message response) {
        assertThat(response).isInstanceOf(Message.ErrorResponse.class);
        assertThat(((Message.ErrorResponse) response).errorType())
                .isEqualTo(NodeRequestHandler.UNKNOWN_STREAM);
    }

    @Test
    void streamedPutIsInvisibleUntilCommittedThenReadsBack() throws Exception {
        byte[] data = random(3 * (1 << 20) + 12_345); // several 1 MiB chunks, ragged slices
        String id = begin(Message.StreamBeginRequest.put(BOX, "big", "application/x-test",
                Map.of("m", "v"), new me.predatorray.candybox.common.ObjectHeaders(
                        Map.of("cache-control", "max-age=60")), null, null, List.of(),
                CandyPrecondition.NONE));
        long sent = append("big", id, data, 700_001);
        assertThat(call(new Message.HeadCandyRequest(BOX, "big")))
                .isInstanceOf(Message.NotFoundResponse.class);

        assertThat(call(new Message.StreamCommitRequest(BOX, "big", id, sent)))
                .isInstanceOf(Message.OkResponse.class);
        Message.HeadCandyResponse head =
                (Message.HeadCandyResponse) call(new Message.HeadCandyRequest(BOX, "big"));
        assertThat(head.contentLength()).isEqualTo(data.length);
        assertThat(head.contentType()).isEqualTo("application/x-test");
        assertThat(head.userMetadata()).containsEntry("m", "v");
        assertThat(head.headers().values()).containsEntry("cache-control", "max-age=60");
        assertThat(head.etag().render()).isEqualTo(
                HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data)));
        Message.CandyDataResponse got =
                (Message.CandyDataResponse) call(new Message.GetCandyRequest(BOX, "big"));
        assertThat(got.data()).isEqualTo(data);
        // The stream is gone once committed.
        assertUnknownStream(call(new Message.StreamCommitRequest(BOX, "big", id, sent)));
        assertThat(node.streamedUploads().size()).isZero();
    }

    @Test
    void streamedPutStoresItsTagsAndRejectsInvalidOnesBeforeAnyByte() {
        me.predatorray.candybox.common.ObjectTags tags =
                new me.predatorray.candybox.common.ObjectTags(Map.of("team", "s3"));
        String id = begin(Message.StreamBeginRequest.put(BOX, "tagged", null, Map.of(),
                me.predatorray.candybox.common.ObjectHeaders.EMPTY, tags, null, null, List.of(),
                CandyPrecondition.NONE));
        long sent = append("tagged", id, random(5000), 1000);
        assertThat(call(new Message.StreamCommitRequest(BOX, "tagged", id, sent)))
                .isInstanceOf(Message.OkResponse.class);
        assertThat(((Message.HeadCandyResponse) call(new Message.HeadCandyRequest(BOX, "tagged")))
                .tags()).isEqualTo(tags);

        Message refused = call(Message.StreamBeginRequest.put(BOX, "bad", null, Map.of(),
                me.predatorray.candybox.common.ObjectHeaders.EMPTY,
                new me.predatorray.candybox.common.ObjectTags(Map.of("k", "v".repeat(257))),
                null, null, List.of(), CandyPrecondition.NONE));
        assertThat(refused).isInstanceOf(Message.ErrorResponse.class);
        assertThat(node.streamedUploads().size()).isZero();
    }

    @Test
    void streamedPartJoinsItsUpload() {
        String uploadId = ((Message.CreateMultipartUploadResponse) call(
                new Message.CreateMultipartUploadRequest(BOX, "mp", null, Map.of()))).uploadId();
        byte[] data = random(2_000_000);
        String id = begin(Message.StreamBeginRequest.part(BOX, "mp", uploadId, 3));
        long sent = append("mp", id, data, 1_000_000);
        Message.UploadPartResponse part = (Message.UploadPartResponse) call(
                new Message.StreamCommitRequest(BOX, "mp", id, sent));
        assertThat(part.partLength()).isEqualTo(data.length);
        Message.ListPartsResponse parts = (Message.ListPartsResponse) call(
                new Message.ListPartsRequest(BOX, "mp", uploadId, 0, 100));
        assertThat(parts.parts()).singleElement().satisfies(p -> {
            assertThat(p.partNumber()).isEqualTo(3);
            assertThat(p.partLength()).isEqualTo(data.length);
        });
    }

    @Test
    void partStreamForAMissingUploadIsRefusedBeforeAnyByte() {
        assertThat(call(Message.StreamBeginRequest.part(BOX, "mp", "no-such-upload", 1)))
                .isInstanceOf(Message.NotFoundResponse.class);
        assertThat(node.streamedUploads().size()).isZero();
    }

    @Test
    void anOutOfOrderAppendFailsTheStream() {
        String id = begin(Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null,
                List.of(), CandyPrecondition.NONE));
        append("k", id, new byte[10], 10);
        Message replayed = call(new Message.StreamAppendRequest(BOX, "k", id, 0, new byte[10]));
        assertThat(replayed).isInstanceOf(Message.ErrorResponse.class);
        assertThat(((Message.ErrorResponse) replayed).message()).contains("offset");
        assertUnknownStream(call(new Message.StreamCommitRequest(BOX, "k", id, 10)));
        assertThat(node.engine(BoxName.of(BOX), "k").openStagedWrites()).isZero();
    }

    @Test
    void aCommitOfTheWrongLengthPublishesNothing() {
        String id = begin(Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null,
                List.of(), CandyPrecondition.NONE));
        append("k", id, new byte[10], 10);
        assertThat(call(new Message.StreamCommitRequest(BOX, "k", id, 20)))
                .isInstanceOf(Message.ErrorResponse.class);
        assertThat(call(new Message.HeadCandyRequest(BOX, "k")))
                .isInstanceOf(Message.NotFoundResponse.class);
        assertThat(node.engine(BoxName.of(BOX), "k").openStagedWrites()).isZero();
    }

    @Test
    void aStreamIsBoundToItsKeyAndPrincipal() {
        Principal alice = Principal.user("alice");
        Principal bob = Principal.user("bob");
        Message.StreamBeginResponse begun = (Message.StreamBeginResponse) callAs(alice,
                Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null, List.of(),
                        CandyPrecondition.NONE));
        String id = begun.streamId();
        assertUnknownStream(callAs(bob, new Message.StreamAppendRequest(BOX, "k", id, 0,
                new byte[1])));
        assertUnknownStream(callAs(alice, new Message.StreamAppendRequest(BOX, "other", id, 0,
                new byte[1])));
        assertThat(callAs(alice, new Message.StreamAppendRequest(BOX, "k", id, 0, new byte[1])))
                .isInstanceOf(Message.OkResponse.class);
        assertThat(callAs(alice, new Message.StreamAbortRequest(BOX, "k", id)))
                .isInstanceOf(Message.OkResponse.class);
        assertUnknownStream(callAs(alice, new Message.StreamCommitRequest(BOX, "k", id, 1)));
    }

    @Test
    void idleStreamsExpireAndReleaseTheirWrite() {
        String id = begin(Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null,
                List.of(), CandyPrecondition.NONE));
        append("k", id, new byte[10], 10);
        clock.advance(StreamedUploads.DEFAULT_IDLE_TIMEOUT_MILLIS - 1);
        assertThat(node.streamedUploads().expireIdle()).isZero();
        clock.advance(2);
        assertThat(node.streamedUploads().expireIdle()).isEqualTo(1);
        assertThat(node.streamedUploads().stats().expired()).isEqualTo(1);
        assertUnknownStream(call(new Message.StreamAppendRequest(BOX, "k", id, 10, new byte[1])));
        assertThat(node.engine(BoxName.of(BOX), "k").openStagedWrites()).isZero();
    }

    @Test
    void openStreamsAreBounded() {
        for (int i = 0; i < StreamedUploads.DEFAULT_MAX_OPEN; i++) {
            begin(Message.StreamBeginRequest.put(BOX, "k" + i, null, Map.of(), null, null,
                    List.of(), CandyPrecondition.NONE));
        }
        assertThat(call(Message.StreamBeginRequest.put(BOX, "one-more", null, Map.of(), null,
                null, List.of(), CandyPrecondition.NONE))).isInstanceOf(Message.BusyResponse.class);
        StreamedUploads.Stats stats = node.streamedUploads().stats();
        assertThat(stats.open()).isEqualTo(StreamedUploads.DEFAULT_MAX_OPEN);
        assertThat(stats.refused()).isEqualTo(1);
        assertThat(HealthServer.renderStreamMetrics(stats))
                .contains("candybox_upload_streams_open " + StreamedUploads.DEFAULT_MAX_OPEN)
                .contains("candybox_upload_streams_refused_total 1");
    }

    @Test
    void theStreamLimitsComeFromTheNodeConfig() {
        CandyboxNode tuned = new CandyboxNode(2, CandyboxConfig.builder()
                .streamedUploadsMaxOpen(2).streamedUploadsIdleTimeoutMillis(50).build(),
                new InMemoryLedgerStore(), new InMemoryCoordinationService(), clock);
        try {
            tuned.createBox(BoxName.of(BOX), 4);
            RequestHandler tunedHandler = tuned.requestHandler();
            java.util.function.Function<String, Message> open = key -> CODEC.decode(
                    tunedHandler.handle(CODEC.encode(Message.StreamBeginRequest.put(BOX, key, null,
                            Map.of(), null, null, List.of(), CandyPrecondition.NONE))));
            assertThat(open.apply("a")).isInstanceOf(Message.StreamBeginResponse.class);
            assertThat(open.apply("b")).isInstanceOf(Message.StreamBeginResponse.class);
            assertThat(open.apply("c")).isInstanceOf(Message.BusyResponse.class);
            clock.advance(51);
            assertThat(tuned.streamedUploads().expireIdle()).isEqualTo(2);
            assertThat(open.apply("c")).isInstanceOf(Message.StreamBeginResponse.class);
        } finally {
            tuned.close();
        }
    }

    @Test
    void conditionalStreamedPutIsEvaluatedAtCommit() {
        assertThat(call(new Message.PutCandyRequest(BOX, "k", null, Map.of(), null, new byte[]{1})))
                .isInstanceOf(Message.OkResponse.class);
        String id = begin(Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null,
                List.of(), CandyPrecondition.MUST_NOT_EXIST));
        append("k", id, new byte[5], 5);
        Message response = call(new Message.StreamCommitRequest(BOX, "k", id, 5));
        assertThat(response).isInstanceOf(Message.ErrorResponse.class);
        assertThat(((Message.ErrorResponse) response).errorType())
                .isEqualTo("PreconditionFailedException");
        assertThat(((Message.CandyDataResponse) call(new Message.GetCandyRequest(BOX, "k"))).data())
                .containsExactly(1);
    }

    @Test
    void aCommitThatLosesTheRaceWithExpiryIsARetriableUnknownStream() throws Exception {
        String id = begin(Message.StreamBeginRequest.put(BOX, "k", null, Map.of(), null, null,
                List.of(), CandyPrecondition.NONE));
        append("k", id, new byte[10], 10);
        StreamedUploads.Upload upload = node.streamedUploads().find(id, BOX, "k",
                me.predatorray.candybox.common.auth.Principal.ANONYMOUS);
        // The sweeper aborted the write after the commit looked the stream up.
        upload.engine.abortStaged(upload.write);
        assertUnknownStream(call(new Message.StreamCommitRequest(BOX, "k", id, 10)));
        assertUnknownStream(call(new Message.StreamAppendRequest(BOX, "k", id, 10, new byte[1])));
    }
}
