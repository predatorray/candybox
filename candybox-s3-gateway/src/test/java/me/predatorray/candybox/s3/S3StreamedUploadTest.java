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
package me.predatorray.candybox.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpVersion;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import me.predatorray.candybox.protocol.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** PutObject / UploadPart bodies larger than one node frame are streamed, not refused (#248). */
class S3StreamedUploadTest {

    /** One frame carries at most this many object bytes. */
    private static final int INLINE = 1000;

    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void setUp() {
        store.createBox("big");
    }

    private static Properties props() {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        p.setProperty("s3.bind", "127.0.0.1:0");
        p.setProperty("max.frame.size.bytes",
                Integer.toString(Message.INLINE_DATA_OVERHEAD_BYTES + INLINE));
        p.setProperty("s3.max-object-bytes", "100000");
        return p;
    }

    private static byte[] random(int n) {
        byte[] b = new byte[n];
        new Random(n).nextBytes(b);
        return b;
    }

    private static String md5(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    // ---- over a real socket, through the whole pipeline ----------------------------------------

    @Test
    void largePutAndPartAreStreamedAndStored() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store)) {
            server.start();
            HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            String base = "http://127.0.0.1:" + server.port();

            byte[] object = random(60_000);
            var put = http.send(java.net.http.HttpRequest.newBuilder(URI.create(base + "/big/obj"))
                    .header("Content-MD5", S3ChecksumsTest.md5(object))
                    .header("x-amz-meta-color", "blue")
                    .header("Cache-Control", "max-age=60")
                    .header("Content-Disposition", "attachment; filename=\"obj.bin\"")
                    .header("Content-Language", "en")
                    .header("x-amz-tagging", "team=s3&env=dev%20test")
                    .PUT(BodyPublishers.ofByteArray(object)).build(), BodyHandlers.ofString());
            assertThat(put.statusCode()).isEqualTo(200);
            assertThat(put.headers().firstValue("ETag")).hasValue('"' + md5(object) + '"');
            assertThat(store.getCandy("big", "obj")).isEqualTo(object);
            assertThat(store.headCandy("big", "obj").userMetadata()).containsEntry("color", "blue");
            // The standard object headers are stored exactly as on the buffered path.
            assertThat(store.headCandy("big", "obj").headers().values())
                    .containsEntry("cache-control", "max-age=60")
                    .containsEntry("content-disposition", "attachment; filename=\"obj.bin\"")
                    .containsEntry("content-language", "en");
            var get = http.send(java.net.http.HttpRequest.newBuilder(URI.create(base + "/big/obj"))
                    .GET().build(), BodyHandlers.ofByteArray());
            assertThat(get.headers().firstValue("Cache-Control")).hasValue("max-age=60");
            // ... and so are the x-amz-tagging tags (#250).
            assertThat(store.headCandy("big", "obj").tags().values())
                    .isEqualTo(Map.of("team", "s3", "env", "dev test"));
            assertThat(get.headers().firstValue("x-amz-tagging-count")).hasValue("2");
            assertThat(store.streamedPuts).isEqualTo(1);

            // A small PUT on the same connection still goes the aggregated way.
            var small = http.send(java.net.http.HttpRequest.newBuilder(URI.create(base + "/big/small"))
                    .PUT(BodyPublishers.ofByteArray(new byte[INLINE])).build(), BodyHandlers.ofString());
            assertThat(small.statusCode()).isEqualTo(200);
            assertThat(store.streamedPuts).isEqualTo(1);

            var create = http.send(java.net.http.HttpRequest.newBuilder(
                    URI.create(base + "/big/mp?uploads")).POST(BodyPublishers.noBody()).build(),
                    BodyHandlers.ofString());
            String uploadId = create.body().replaceAll("(?s).*<UploadId>(.*)</UploadId>.*", "$1");
            byte[] part = random(30_000);
            var up = http.send(java.net.http.HttpRequest.newBuilder(URI.create(base
                            + "/big/mp?partNumber=1&uploadId=" + uploadId))
                    .expectContinue(true)
                    .PUT(BodyPublishers.ofByteArray(part)).build(), BodyHandlers.ofString());
            assertThat(up.statusCode()).isEqualTo(200);
            assertThat(up.headers().firstValue("ETag")).hasValue('"' + md5(part) + '"');
            assertThat(store.streamedParts).isEqualTo(1);
        }
    }

    @Test
    void aStreamedBodyFailingItsDigestIsRefusedAndTheConnectionStaysUsable() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store);
             Socket socket = start(server)) {
            byte[] object = random(5_000);
            OutputStream out = socket.getOutputStream();
            out.write(ascii("PUT /big/k HTTP/1.1\r\nHost: x\r\nContent-Length: 5000\r\n"
                    + "Content-MD5: " + S3ChecksumsTest.md5(random(10)) + "\r\n\r\n"));
            out.write(object);
            out.write(ascii("GET /big/k HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"));
            String responses = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(responses).startsWith("HTTP/1.1 400").contains("<Code>BadDigest</Code>");
            assertThat(responses.substring(12)).contains("HTTP/1.1 404");
            assertThatThrownBy(() -> store.getCandy("big", "k")).isInstanceOf(RuntimeException.class);
        }
    }

    @Test
    void aStreamedUploadRefusedBeforeItsBodyIsReadClosesAfterTheBody() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store);
             Socket socket = start(server)) {
            OutputStream out = socket.getOutputStream();
            // Refused from its headers alone (SSE is unsupported), before any body byte is read.
            out.write(ascii("PUT /big/k HTTP/1.1\r\nHost: x\r\nContent-Length: 5000\r\n"
                    + "x-amz-server-side-encryption: AES256\r\n\r\n"));
            out.write(new byte[5000]);
            out.write(ascii("GET /big/k HTTP/1.1\r\nHost: x\r\n\r\n"));
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 501").containsIgnoringCase("connection: close");
            assertThat(response.substring(12)).doesNotContain("HTTP/1.1"); // closed, nothing else
        }
    }

    @Test
    void aStreamedAwsChunkedPutIsUnframedAndKeepsOnlyTheRealContentEncoding() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store);
             Socket socket = start(server)) {
            byte[] object = random(INLINE * 5 + 1);
            ByteArrayOutputStream framed = new ByteArrayOutputStream();
            for (int pos = 0; pos < object.length; pos += 777) {
                int n = Math.min(777, object.length - pos);
                framed.writeBytes(ascii(Integer.toHexString(n) + "\r\n"));
                framed.write(object, pos, n);
                framed.writeBytes(ascii("\r\n"));
            }
            framed.writeBytes(ascii("0\r\n\r\n"));
            OutputStream out = socket.getOutputStream();
            out.write(ascii("PUT /big/gz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n"
                    + "Content-Length: " + framed.size() + "\r\n"
                    + "x-amz-decoded-content-length: " + object.length + "\r\n"
                    + "Content-Encoding: aws-chunked,gzip\r\n"
                    + "x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER\r\n\r\n"));
            out.write(framed.toByteArray());
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 200");
            assertThat(store.streamedPuts).isEqualTo(1);
            assertThat(store.getCandy("big", "gz")).isEqualTo(object);
            assertThat(store.headCandy("big", "gz").headers().values())
                    .containsEntry("content-encoding", "gzip");
        }
    }

    @Test
    void aRefusedUploadWaitingForContinueGetsNoContinueAndIsClosedAtOnce() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store);
             Socket socket = start(server)) {
            // No such upload: refused by the node's stream begin, before any body is invited.
            socket.getOutputStream().write(ascii("PUT /big/k?partNumber=1&uploadId=nope HTTP/1.1\r\n"
                    + "Host: x\r\nContent-Length: 50000\r\nExpect: 100-continue\r\n\r\n"));
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 404").doesNotContain("100 Continue");
            assertThat(store.streamedParts).isEqualTo(1);
        }
    }

    @Test
    void aRefusedUploadIsDrainedOnlyUpToTheLimitBeforeTheConnectionCloses() throws Exception {
        Properties props = props();
        props.setProperty("s3.max-object-bytes", Long.toString(1L << 30));
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props, Map.of()), store);
             Socket socket = start(server)) {
            OutputStream out = socket.getOutputStream();
            out.write(ascii("PUT /big/k HTTP/1.1\r\nHost: x\r\nContent-Length: " + (1L << 30)
                    + "\r\nx-amz-server-side-encryption: AES256\r\n\r\n"));
            CompletableFuture<Long> sent = CompletableFuture.supplyAsync(() -> {
                byte[] block = new byte[64 << 10];
                long total = 0;
                try {
                    while (total < (1L << 30)) {
                        out.write(block);
                        total += block.length;
                    }
                } catch (java.io.IOException closed) {
                    // the gateway closed the connection
                }
                return total;
            });
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 501");
            // The writer stops long before the declared gigabyte.
            assertThat(sent.get(20, TimeUnit.SECONDS)).isLessThan(256L << 20);
        }
    }

    @Test
    void anUploadOverTheObjectLimitIsRefused() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store)) {
            server.start();
            HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            var put = http.send(java.net.http.HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + server.port() + "/big/huge"))
                    .PUT(BodyPublishers.ofByteArray(new byte[100_001])).build(),
                    BodyHandlers.ofString());
            assertThat(put.statusCode()).isEqualTo(400);
            assertThat(put.body()).contains("<Code>EntityTooLarge</Code>");
            assertThat(store.streamedPuts).isZero();
        }
    }

    @Test
    void anUndeclaredLengthUploadIsAggregatedWhenSmallAndStreamedWhenLarge() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store);
             Socket socket = start(server)) {
            byte[] small = random(INLINE);
            byte[] large = random(INLINE * 7 + 3);
            OutputStream out = socket.getOutputStream();
            out.write(chunkedPut("/big/small", small, false));
            out.write(chunkedPut("/big/large", large, true));
            String responses = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(responses.split("HTTP/1.1 200", -1)).hasSize(3);
            assertThat(store.getCandy("big", "small")).isEqualTo(small);
            assertThat(store.getCandy("big", "large")).isEqualTo(large);
            assertThat(store.streamedPuts).isEqualTo(1);
        }
    }

    @Test
    void aClientThatGoesAwayMidBodyStoresNothing() throws Exception {
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(), Map.of()), store)) {
            try (Socket socket = start(server)) {
                socket.getOutputStream().write(ascii(
                        "PUT /big/k HTTP/1.1\r\nHost: x\r\nContent-Length: 5000\r\n\r\n"));
                socket.getOutputStream().write(new byte[3000]);
                socket.getOutputStream().flush();
            }
            long deadline = System.currentTimeMillis() + 5_000;
            while (store.streamedPuts == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            Thread.sleep(200);
            assertThat(store.streamedPuts).isEqualTo(1);
            assertThatThrownBy(() -> store.getCandy("big", "k")).isInstanceOf(RuntimeException.class);
        }
    }

    private static byte[] chunkedPut(String uri, byte[] body, boolean close) {
        ByteArrayOutputStream req = new ByteArrayOutputStream();
        req.writeBytes(ascii("PUT " + uri + " HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n"
                + (close ? "Connection: close\r\n" : "") + "\r\n"));
        for (int pos = 0; pos < body.length; pos += 300) {
            int n = Math.min(300, body.length - pos);
            req.writeBytes(ascii(Integer.toHexString(n) + "\r\n"));
            req.write(body, pos, n);
            req.writeBytes(ascii("\r\n"));
        }
        req.writeBytes(ascii("0\r\n\r\n"));
        return req.toByteArray();
    }

    private static Socket start(S3GatewayServer server) throws Exception {
        server.start();
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(10_000);
        return socket;
    }

    // ---- the streamer on its own ----------------------------------------------------------------

    private EmbeddedChannel streamerChannel() {
        return new EmbeddedChannel(new S3UploadStreamer(INLINE, 100_000, 60_000),
                new S3BodyLimitHandler(INLINE, 100_000), new HttpObjectAggregator(INLINE * 2));
    }

    private static HttpRequest put(String uri, long contentLength) {
        HttpRequest put = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.PUT, uri);
        if (contentLength >= 0) {
            put.headers().set(HttpHeaderNames.CONTENT_LENGTH, contentLength);
        } else {
            put.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        }
        return put;
    }

    @Test
    void onlyLargeObjectUploadsAreStreamed() {
        assertThat(S3UploadStreamer.isObjectUpload(put("/b/k", 1))).isTrue();
        assertThat(S3UploadStreamer.isObjectUpload(put("/b/k?partNumber=2&uploadId=u&x-id=UploadPart", 1)))
                .isTrue();
        assertThat(S3UploadStreamer.isObjectUpload(put("/b/k?acl", 1))).isFalse();
        assertThat(S3UploadStreamer.isObjectUpload(put("/b/k?tagging", 1))).isFalse();
        assertThat(S3UploadStreamer.isObjectUpload(put("/b", 1))).isFalse();
        assertThat(S3UploadStreamer.isObjectUpload(put("/b/k?x=%zz", 1))).isFalse();
        HttpRequest copy = put("/b/k", 0);
        copy.headers().set("x-amz-copy-source", "/b/src");
        assertThat(S3UploadStreamer.isObjectUpload(copy)).isFalse();
        HttpRequest get = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/b/k");
        assertThat(S3UploadStreamer.isObjectUpload(get)).isFalse();
    }

    @Test
    void aDeclaredLargeUploadGoesOnAsAStreamFedAsItArrives() throws Exception {
        EmbeddedChannel ch = streamerChannel();
        HttpRequest put = put("/big/k", 2500);
        put.headers().set(HttpHeaderNames.EXPECT, HttpHeaderValues.CONTINUE);
        ch.writeInbound(put);
        S3UploadStreamer.Streamed streamed = ch.readInbound();
        assertThat(streamed.request().headers().contains(HttpHeaderNames.EXPECT)).isFalse();
        // 100 Continue waits until the handler reads the body (after auth and the node's begin).
        assertThat((Object) ch.readOutbound()).isNull();
        assertThat(streamed.body().awaitingContinue()).isTrue();

        ch.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(random(1500))));
        ch.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[1000])));
        assertThat((Object) ch.readInbound()).isNull();
        byte[] body = streamed.body().readAllBytes();
        assertThat(body).hasSize(2500);
        ch.runPendingTasks();
        FullHttpResponse proceed = ch.readOutbound();
        assertThat(proceed.status().code()).isEqualTo(100);
        proceed.release();
        assertThat(streamed.body().isComplete()).isTrue();

        // The next request is ordinary again.
        ch.writeInbound(put("/big/small", 10), new DefaultLastHttpContent(
                Unpooled.wrappedBuffer(new byte[10])));
        FullHttpRequest small = ch.readInbound();
        assertThat(small.content().readableBytes()).isEqualTo(10);
        small.release();
        ch.finishAndReleaseAll();
    }

    @Test
    void anUndeclaredUploadIsBufferedOnlyUntilItOutgrowsOneFrame() throws Exception {
        EmbeddedChannel ch = streamerChannel();
        ch.writeInbound(put("/big/small", -1),
                new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[600])),
                new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[400])));
        FullHttpRequest small = ch.readInbound();
        assertThat(small.content().readableBytes()).isEqualTo(INLINE);
        assertThat(small.headers().get(HttpHeaderNames.CONTENT_LENGTH)).isEqualTo("1000");
        small.release();

        ch.writeInbound(put("/big/large", -1),
                new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[600])),
                new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[600])));
        S3UploadStreamer.Streamed streamed = ch.readInbound();
        ch.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[5])));
        assertThat(streamed.body().readAllBytes()).hasSize(1205);
        ch.finishAndReleaseAll();
    }

    @Test
    void aDeclaredUploadOverTheLimitIsLeftToTheLimitHandler() {
        EmbeddedChannel ch = streamerChannel();
        ch.writeInbound(put("/big/huge", 100_001));
        assertThat((Object) ch.readInbound()).isInstanceOf(S3BodyLimitHandler.Rejected.class);
        ch.finishAndReleaseAll();
    }

    // ---- the body's buffering --------------------------------------------------------------------

    @Test
    void readingIsPausedAboveTheHighWatermarkAndResumedBelowTheLow() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel();
        S3StreamingBody body = new S3StreamingBody(ch, 60_000);
        int piece = 64 << 10;
        int offered = 0;
        while (ch.config().isAutoRead()) {
            body.offer(Unpooled.wrappedBuffer(new byte[piece]), false);
            offered += piece;
        }
        assertThat(offered).isGreaterThan(S3StreamingBody.HIGH_WATERMARK)
                .isLessThanOrEqualTo(S3StreamingBody.HIGH_WATERMARK + piece);
        byte[] buf = new byte[piece];
        int read = 0;
        while (offered - read >= S3StreamingBody.LOW_WATERMARK) {
            read += body.read(buf, 0, buf.length);
            ch.runPendingTasks();
            if (offered - read >= S3StreamingBody.LOW_WATERMARK) {
                assertThat(ch.config().isAutoRead()).isFalse();
            }
        }
        ch.runPendingTasks();
        assertThat(ch.config().isAutoRead()).isTrue();
        body.offer(Unpooled.EMPTY_BUFFER, true);
        assertThat(body.readAllBytes()).hasSize(offered - read);
        assertThat(body.isComplete()).isTrue();
    }

    @Test
    void aBodyCutOffByTheConnectionIsIncomplete() {
        EmbeddedChannel ch = new EmbeddedChannel();
        S3StreamingBody body = new S3StreamingBody(ch, 60_000);
        CompletableFuture<Throwable> failure = CompletableFuture.supplyAsync(() -> {
            try {
                body.readAllBytes();
                return null;
            } catch (Throwable t) {
                return t;
            }
        });
        body.offer(Unpooled.wrappedBuffer(new byte[10]), false);
        body.connectionClosed();
        assertThat(failure.orTimeout(5, TimeUnit.SECONDS).join())
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.INCOMPLETE_BODY));
        assertThat(body.received()).isDone();
    }

    @Test
    void aStalledBodyTimesOut() {
        S3StreamingBody body = new S3StreamingBody(new EmbeddedChannel(), 50);
        assertThatThrownBy(() -> body.read(new byte[1], 0, 1))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.REQUEST_TIMEOUT));
    }

    @Test
    void aDiscardedBodyDropsWhatArrivesAndReadsAsEnded() throws Exception {
        S3StreamingBody body = new S3StreamingBody(new EmbeddedChannel(), 60_000);
        io.netty.buffer.ByteBuf early = Unpooled.wrappedBuffer(new byte[10]);
        body.offer(early, false);
        body.discard();
        assertThat(early.refCnt()).isZero();
        io.netty.buffer.ByteBuf late = Unpooled.wrappedBuffer(new byte[10]);
        body.offer(late, true);
        assertThat(late.refCnt()).isZero();
        assertThat(body.read(new byte[1], 0, 1)).isEqualTo(-1);
        assertThat(body.received()).isDone();
        assertThat(body.isComplete()).isFalse();
        InputStream unused = body;
        assertThat(unused).isNotNull();
    }

    @Test
    void readingIsAlreadyOffWhenTheReaderSeesTheEndOfTheBody() throws Exception {
        // The handler turns reading back on (from another thread) only after the reader saw the
        // end; reading must be off by then, or that resume could be overtaken (#276).
        for (int round = 0; round < 20; round++) {
            EmbeddedChannel ch = new SlowPauseChannel();
            S3StreamingBody body = new S3StreamingBody(ch, 60_000);
            CompletableFuture<Boolean> autoReadAtEnd = CompletableFuture.supplyAsync(() -> {
                byte[] buf = new byte[64];
                try {
                    while (body.read(buf, 0, buf.length) >= 0) {
                        // drain
                    }
                } catch (java.io.IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
                return ch.config().isAutoRead();
            });
            body.offer(Unpooled.wrappedBuffer(new byte[10]), false);
            body.offer(Unpooled.wrappedBuffer(new byte[10]), true);
            assertThat(autoReadAtEnd.get(10, TimeUnit.SECONDS)).as("round " + round).isFalse();
            assertThat(ch.config().isAutoRead()).isFalse();
            ch.finishAndReleaseAll();
        }
    }

    /** A channel whose {@code setAutoRead(false)} takes a while, to widen the race above. */
    private static final class SlowPauseChannel extends EmbeddedChannel {
        private io.netty.channel.ChannelConfig slow;

        @Override
        public synchronized io.netty.channel.ChannelConfig config() {
            if (slow == null) {
                slow = new io.netty.channel.DefaultChannelConfig(this) {
                    @Override
                    public io.netty.channel.ChannelConfig setAutoRead(boolean autoRead) {
                        if (!autoRead) {
                            try {
                                Thread.sleep(20);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return super.setAutoRead(autoRead);
                    }
                };
            }
            return slow;
        }
    }
}
