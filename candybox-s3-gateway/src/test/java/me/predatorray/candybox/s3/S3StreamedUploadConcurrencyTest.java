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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.ProtocolException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Streamed uploads run off the worker threads, capped per gateway (#276): slow uploads must not
 * stall unrelated requests, and uploads over the cap get 503 SlowDown.
 */
class S3StreamedUploadConcurrencyTest {

    private static final int INLINE = 1000;
    private static final int WORKER_THREADS = 2;
    private static final int BODY = 5_000;

    /** A fake whose streamed puts may run concurrently: the body is read outside its lock. */
    static class ConcurrentStore extends FakeCandyStore {
        final AtomicInteger reading = new AtomicInteger();
        volatile RuntimeException failStreams;

        @Override
        public void putCandyStream(String box, String key, InputStream data, String contentType,
                                   Map<String, String> userMetadata, ObjectHeaders headers,
                                   String owner, List<String> grants,
                                   CandyPrecondition precondition) {
            reading.incrementAndGet();
            if (failStreams != null) {
                throw failStreams;
            }
            byte[] body;
            try {
                body = data.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            synchronized (this) {
                putCandy(box, key, body, contentType, userMetadata, headers, owner, grants,
                        precondition);
            }
        }
    }

    private final ConcurrentStore store = new ConcurrentStore();

    @BeforeEach
    void setUp() {
        store.createBox("big");
        store.putCandy("big", "existing", "hello".getBytes(StandardCharsets.UTF_8),
                "text/plain", Map.of());
    }

    private static Properties props(int maxStreamed) {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        p.setProperty("s3.bind", "127.0.0.1:0");
        p.setProperty("s3.worker-threads", Integer.toString(WORKER_THREADS));
        p.setProperty("s3.streamed-uploads.max", Integer.toString(maxStreamed));
        p.setProperty("max.frame.size.bytes",
                Integer.toString(Message.INLINE_DATA_OVERHEAD_BYTES + INLINE));
        p.setProperty("s3.max-object-bytes", "100000");
        return p;
    }

    private static S3GatewayServer server(Properties props, CandyStore store) {
        S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props, Map.of()), store);
        server.start();
        return server;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static Socket connect(S3GatewayServer server) throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(10_000);
        return socket;
    }

    /** Opens a streamed PUT and sends only the first {@code sent} body bytes. */
    private static Socket slowUpload(S3GatewayServer server, String key, int sent,
                                     boolean expectContinue) throws IOException {
        Socket socket = connect(server);
        OutputStream out = socket.getOutputStream();
        out.write(ascii("PUT /big/" + key + " HTTP/1.1\r\nHost: x\r\nContent-Length: " + BODY
                + "\r\n" + (expectContinue ? "Expect: 100-continue\r\n" : "") + "\r\n"));
        out.write(new byte[sent]);
        out.flush();
        return socket;
    }

    /** Reads one response's status line and headers (the body is left unread). */
    private static String readHead(InputStream in) throws IOException {
        ByteArrayOutputStream head = new ByteArrayOutputStream();
        int b;
        while (!head.toString(StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n")
                && (b = in.read()) >= 0) {
            head.write(b);
        }
        return head.toString(StandardCharsets.ISO_8859_1);
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not reached in 10 s");
            }
            Thread.sleep(5);
        }
    }

    @Test
    void slowStreamedUploadsDoNotBlockUnrelatedRequests() throws Exception {
        int uploads = WORKER_THREADS * 2; // at least one slow upload pinned on every worker thread
        try (S3GatewayServer server = server(props(16), store)) {
            List<Socket> slow = new ArrayList<>();
            try {
                for (int i = 0; i < uploads; i++) {
                    slow.add(slowUpload(server, "slow-" + i, 100, false));
                    int started = i + 1;
                    awaitTrue(() -> store.reading.get() == started);
                }
                assertThat(server.streamedUploads().active()).isEqualTo(uploads);
                assertThat(server.streamedUploadMetrics())
                        .contains("candybox_s3_streamed_uploads_active " + uploads)
                        .contains("candybox_s3_streamed_uploads_max 16");

                // Fresh connections spread over every worker thread are answered at once, while
                // all the uploads are still waiting for their bodies.
                long begin = System.nanoTime();
                for (int i = 0; i < WORKER_THREADS * 3; i++) {
                    try (Socket other = connect(server)) {
                        other.setSoTimeout(3_000);
                        String method = i % 2 == 0 ? "GET" : "HEAD";
                        other.getOutputStream().write(ascii(method
                                + " /big/existing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"));
                        String response = new String(other.getInputStream().readAllBytes(),
                                StandardCharsets.ISO_8859_1);
                        assertThat(response).as(method).startsWith("HTTP/1.1 200");
                        if (method.equals("GET")) {
                            assertThat(response).endsWith("hello");
                        }
                    }
                }
                assertThat(System.nanoTime() - begin).isLessThan(5_000_000_000L);
                assertThat(store.reading.get()).isEqualTo(uploads);

                // The slow uploads then finish normally.
                for (int i = 0; i < uploads; i++) {
                    Socket socket = slow.get(i);
                    socket.getOutputStream().write(new byte[BODY - 100]);
                    socket.getOutputStream().flush();
                    assertThat(readHead(socket.getInputStream())).startsWith("HTTP/1.1 200");
                    assertThat(store.getCandy("big", "slow-" + i)).hasSize(BODY);
                }
                awaitTrue(() -> server.streamedUploads().active() == 0);
                assertThat(server.streamedUploads().startedTotal()).isEqualTo(uploads);
                assertThat(server.streamedUploads().rejectedTotal()).isZero();
            } finally {
                for (Socket socket : slow) {
                    socket.close();
                }
            }
        }
    }

    @Test
    void uploadsOverTheCapAreRefusedWithSlowDownBeforeTheirBodyIsRead() throws Exception {
        try (S3GatewayServer server = server(props(1), store);
             Socket held = slowUpload(server, "held", 100, false)) {
            awaitTrue(() -> store.reading.get() == 1);

            // One more upload, body on its way: 503 SlowDown, then the connection closes.
            try (Socket refused = connect(server)) {
                OutputStream out = refused.getOutputStream();
                out.write(ascii("PUT /big/refused HTTP/1.1\r\nHost: x\r\nContent-Length: " + BODY
                        + "\r\n\r\n"));
                out.write(new byte[BODY]);
                out.write(ascii("GET /big/existing HTTP/1.1\r\nHost: x\r\n\r\n"));
                String response = new String(refused.getInputStream().readAllBytes(),
                        StandardCharsets.ISO_8859_1);
                assertThat(response).startsWith("HTTP/1.1 503")
                        .contains("<Code>SlowDown</Code>")
                        .containsIgnoringCase("retry-after: 1")
                        .containsIgnoringCase("connection: close");
                assertThat(response.substring(12)).doesNotContain("HTTP/1.1"); // nothing else
            }
            // Waiting for 100 Continue: refused at once, and no 100 Continue is sent.
            try (Socket waiting = slowUpload(server, "waiting", 0, true)) {
                String response = new String(waiting.getInputStream().readAllBytes(),
                        StandardCharsets.ISO_8859_1);
                assertThat(response).startsWith("HTTP/1.1 503").doesNotContain("100 Continue");
            }
            assertThat(store.reading.get()).isEqualTo(1);
            assertThat(server.streamedUploads().rejectedTotal()).isEqualTo(2);
            assertThat(server.streamedUploadMetrics())
                    .contains("candybox_s3_streamed_uploads_rejected_total 2");

            // Small uploads are not streamed, so the cap does not apply to them.
            try (Socket small = connect(server)) {
                small.getOutputStream().write(ascii("PUT /big/small HTTP/1.1\r\nHost: x\r\n"
                        + "Content-Length: 10\r\nConnection: close\r\n\r\n0123456789"));
                assertThat(new String(small.getInputStream().readAllBytes(),
                        StandardCharsets.ISO_8859_1)).startsWith("HTTP/1.1 200");
            }

            held.getOutputStream().write(new byte[BODY - 100]);
            assertThat(readHead(held.getInputStream())).startsWith("HTTP/1.1 200");
            awaitTrue(() -> server.streamedUploads().active() == 0);
            // A slot is free again.
            try (Socket next = slowUpload(server, "next", BODY, false)) {
                assertThat(readHead(next.getInputStream())).startsWith("HTTP/1.1 200");
            }
            assertThat(store.getCandy("big", "next")).hasSize(BODY);
            assertThatThrownBy(() -> store.getCandy("big", "refused"))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    @Test
    void requestsPipelinedBehindAStreamedUploadAreAnsweredInOrder() throws Exception {
        try (S3GatewayServer server = server(props(4), store);
             Socket socket = connect(server)) {
            OutputStream out = socket.getOutputStream();
            out.write(ascii("PUT /big/first HTTP/1.1\r\nHost: x\r\nContent-Length: " + BODY
                    + "\r\n\r\n"));
            out.write(new byte[BODY]);
            out.write(ascii("HEAD /big/first HTTP/1.1\r\nHost: x\r\n\r\n"));
            out.write(ascii("GET /big/existing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"));
            String responses = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            String[] statuses = responses.split("HTTP/1.1 ", -1);
            assertThat(statuses).hasSize(4);
            assertThat(statuses[1]).startsWith("200"); // the PUT
            assertThat(statuses[2]).startsWith("200").containsIgnoringCase("content-length: " + BODY);
            assertThat(statuses[3]).startsWith("200").endsWith("hello");
        }
    }

    @Test
    void aMalformedChunkInAStreamedBodyFailsTheUploadAndClosesTheConnection() throws Exception {
        try (S3GatewayServer server = server(props(4), store);
             Socket socket = connect(server)) {
            OutputStream out = socket.getOutputStream();
            out.write(ascii("PUT /big/bad HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"));
            for (int i = 0; i < 5; i++) { // over one frame: streamed
                out.write(ascii("12c\r\n"));
                out.write(new byte[300]);
                out.write(ascii("\r\n"));
            }
            out.write(ascii("zz\r\n")); // not a chunk size
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 400").contains("<Code>InvalidRequest</Code>")
                    .containsIgnoringCase("connection: close");
            assertThatThrownBy(() -> store.getCandy("big", "bad"))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    @Test
    void aMalformedChunkInABufferedBodyIsRefusedAndNothingIsStored() throws Exception {
        try (S3GatewayServer server = server(props(4), store);
             Socket socket = connect(server)) {
            socket.getOutputStream().write(ascii("PUT /big/bad HTTP/1.1\r\nHost: x\r\n"
                    + "Transfer-Encoding: chunked\r\n\r\na\r\n0123456789\r\nzz\r\n"));
            String response = new String(socket.getInputStream().readAllBytes(),
                    StandardCharsets.ISO_8859_1);
            assertThat(response).startsWith("HTTP/1.1 400").contains("<Code>InvalidRequest</Code>");
            assertThatThrownBy(() -> store.getCandy("big", "bad"))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    @Test
    void aNodeConnectionLostDuringAStreamIsARetriable503() throws Exception {
        store.failStreams = new ProtocolException("RPC failed", new java.io.EOFException());
        try (S3GatewayServer server = server(props(4), store);
             Socket socket = slowUpload(server, "lost", BODY, false)) {
            String head = readHead(socket.getInputStream());
            assertThat(head).startsWith("HTTP/1.1 503").containsIgnoringCase("retry-after: 1");
        }
    }

    @Test
    void aDeterministicProtocolErrorDuringAStreamStaysA500() throws Exception {
        store.failStreams = new ProtocolException("Frame payload 99 exceeds max 98");
        try (S3GatewayServer server = server(props(4), store);
             Socket socket = slowUpload(server, "codec", BODY, false)) {
            assertThat(readHead(socket.getInputStream())).startsWith("HTTP/1.1 500");
        }
    }
}
