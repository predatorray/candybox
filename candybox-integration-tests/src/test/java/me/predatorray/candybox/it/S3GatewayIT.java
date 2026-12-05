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
package me.predatorray.candybox.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import me.predatorray.candybox.bookkeeper.bk.BookKeeperLedgerStore;
import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
import me.predatorray.candybox.protocol.FrameCodec;
import me.predatorray.candybox.protocol.transport.TcpTransport;
import me.predatorray.candybox.protocol.transport.TcpTransportServer;
import me.predatorray.candybox.s3.S3Gateway;
import me.predatorray.candybox.s3.S3GatewayConfig;
import me.predatorray.candybox.server.CandyboxNode;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * End-to-end test of the S3 gateway over the full stack: embedded BookKeeper, in-process ZooKeeper, a
 * real Candybox node, and the Netty gateway, driven with the JDK HTTP client (anonymous, path-style —
 * exactly how a load balancer would forward). Exercises the bucket/object lifecycle and the
 * MD5 ETag round-trip. See {@code S3_GATEWAY_PLAN.md} §13.
 */
class S3GatewayIT {

    private static final long ROUTER_CACHE_TTL_MILLIS = 1_000;
    private static final long ROUTER_UNOWNED_RETRY_MILLIS = 3_000;

    private static EmbeddedBookKeeper bookKeeper;
    private static TestingServer zookeeper;

    private static CandyboxNode node;
    private static TcpTransportServer transportServer;
    private static TcpTransport transport;
    private static ZooKeeperCoordinationService nodeCoord;
    private static ZooKeeperCoordinationService clientCoord;
    private static BookKeeperLedgerStore store;
    private static CandyboxClient client;
    private static S3Gateway gateway;

    private static HttpClient http;
    private static String baseUri;

    @BeforeAll
    static void start() throws Exception {
        bookKeeper = new EmbeddedBookKeeper(3);
        zookeeper = new TestingServer(true);

        CandyboxConfig config = CandyboxConfig.builder().build();
        int nodePort = freePort();
        store = new BookKeeperLedgerStore(bookKeeper.clientConfiguration(), "candybox".getBytes(StandardCharsets.UTF_8));
        nodeCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        node = new CandyboxNode(1, config, store, nodeCoord, SystemClock.INSTANCE, "127.0.0.1:" + nodePort);
        transportServer = new TcpTransportServer(nodePort, node.requestHandler(), new FrameCodec());

        transport = new TcpTransport();
        clientCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        client = new CandyboxClient(transport, clientCoord,
                CandyboxConfig.builder().routerCacheTtlMillis(ROUTER_CACHE_TTL_MILLIS)
                        .routerUnownedRetryMillis(ROUTER_UNOWNED_RETRY_MILLIS).build());

        Properties props = new Properties();
        props.setProperty("zookeeper.connect", zookeeper.getConnectString());
        props.setProperty("s3.bind", "127.0.0.1:0");
        gateway = new S3Gateway(S3GatewayConfig.fromProperties(props, java.util.Map.of()), client);
        gateway.start();

        // The gateway speaks HTTP/1.1 only; pin the client so it doesn't attempt an h2c upgrade.
        http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        baseUri = "http://127.0.0.1:" + gateway.port();
    }

    @AfterAll
    static void stop() throws Exception {
        closeQuietly(gateway);
        closeQuietly(client);
        closeQuietly(transport);
        closeQuietly(transportServer);
        closeQuietly(node);
        closeQuietly(nodeCoord);
        closeQuietly(clientCoord);
        closeQuietly(store);
        if (zookeeper != null) {
            zookeeper.close();
        }
        if (bookKeeper != null) {
            bookKeeper.close();
        }
    }

    @Test
    void bucketDeletedByAnotherClientReturnsNoSuchBucket() throws Exception {
        assertThat(send("PUT", "/stale", null).statusCode()).isEqualTo(200);
        // The gateway's client now caches the bucket's partition count and owner.
        assertThat(send("GET", "/stale?list-type=2", null).statusCode()).isEqualTo(200);

        try (TcpTransport t2 = new TcpTransport();
             ZooKeeperCoordinationService c2 = new ZooKeeperCoordinationService(
                     zookeeper.getConnectString(), SystemClock.INSTANCE);
             CandyboxClient other = new CandyboxClient(t2, c2, CandyboxConfig.builder().build())) {
            other.deleteBox("stale", true);
        }

        // Before the cached owner expires (the stale owner answers NOT_FOUND) and after (no owner).
        assertNoSuchBucket(send("GET", "/stale?list-type=2", null));
        Thread.sleep(ROUTER_CACHE_TTL_MILLIS + 500);
        assertNoSuchBucket(send("GET", "/stale?list-type=2", null));
        assertNoSuchBucket(send("GET", "/stale?uploads", null));
        assertNoSuchBucket(send("GET", "/stale/k", null));
    }

    @Test
    void unownedPartitionReturnsServiceUnavailableNotNoSuchKey() throws Exception {
        assertThat(send("PUT", "/gap", null).statusCode()).isEqualTo(200);
        assertThat(send("PUT", "/gap/k", "v".getBytes(StandardCharsets.UTF_8)).statusCode()).isEqualTo(200);

        node.releaseBox(BoxName.of("gap"));
        try {
            HttpResponse<String> get = send("GET", "/gap/k", null);
            assertThat(get.statusCode()).isEqualTo(503);
            assertThat(get.headers().firstValue("Retry-After")).isPresent();
            assertThat(get.body()).contains("<Code>ServiceUnavailable</Code>");
        } finally {
            node.openBox(BoxName.of("gap"));
        }
        assertThat(send("GET", "/gap/k", null).statusCode()).isEqualTo(200);
    }

    @Test
    void requestDuringAShortOwnershipGapSucceeds() throws Exception {
        assertThat(send("PUT", "/brief", null).statusCode()).isEqualTo(200);
        assertThat(send("PUT", "/brief/k", "v".getBytes(StandardCharsets.UTF_8)).statusCode()).isEqualTo(200);

        node.releaseBox(BoxName.of("brief"));
        Thread reopen = new Thread(() -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            node.openBox(BoxName.of("brief"));
        });
        reopen.start();
        try {
            HttpResponse<String> get = send("GET", "/brief/k", null);
            assertThat(get.statusCode()).isEqualTo(200);
            assertThat(get.body()).isEqualTo("v");
        } finally {
            reopen.join();
        }
    }

    private static void assertNoSuchBucket(HttpResponse<String> response) {
        assertThat(response.statusCode()).isEqualTo(404);
        assertThat(response.body()).contains("<Code>NoSuchBucket</Code>");
    }

    @Test
    void fullBucketAndObjectLifecycle() throws Exception {
        // Create bucket.
        assertThat(send("PUT", "/photos", null).statusCode()).isEqualTo(200);

        // Put an object.
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8);
        HttpResponse<String> put = send("PUT", "/photos/hello.txt", data, "Content-Type", "text/plain");
        assertThat(put.statusCode()).isEqualTo(200);
        String etag = put.headers().firstValue("ETag").orElseThrow();
        assertThat(etag).hasSize(34); // 32 hex chars + surrounding quotes
        assertThat(etag).isEqualTo("\"" + java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("MD5").digest(data)) + "\"");

        // Get it back, bytes and ETag must match.
        HttpResponse<byte[]> get = http.send(
                HttpRequest.newBuilder(URI.create(baseUri + "/photos/hello.txt")).GET().build(),
                BodyHandlers.ofByteArray());
        assertThat(get.statusCode()).isEqualTo(200);
        assertThat(get.body()).isEqualTo(data);
        assertThat(get.headers().firstValue("ETag")).hasValue(etag);
        assertThat(get.headers().firstValue("Content-Type")).hasValue("text/plain");

        // Head.
        HttpResponse<String> head = send("HEAD", "/photos/hello.txt", null);
        assertThat(head.statusCode()).isEqualTo(200);
        assertThat(head.headers().firstValue("Content-Length")).hasValue(Integer.toString(data.length));

        // List (ListObjectsV2).
        HttpResponse<String> list = send("GET", "/photos?list-type=2", null);
        assertThat(list.statusCode()).isEqualTo(200);
        assertThat(list.body()).contains("<Key>hello.txt</Key>").contains("<IsTruncated>false</IsTruncated>");

        // Server-side copy within the bucket.
        HttpResponse<String> copy = send("PUT", "/photos/copy.txt", new byte[0],
                "x-amz-copy-source", "/photos/hello.txt");
        assertThat(copy.statusCode()).isEqualTo(200);
        assertThat(copy.body()).contains("<CopyObjectResult>");
        HttpResponse<byte[]> getCopy = http.send(
                HttpRequest.newBuilder(URI.create(baseUri + "/photos/copy.txt")).GET().build(),
                BodyHandlers.ofByteArray());
        assertThat(getCopy.body()).isEqualTo(data);

        // Delete objects, then the (now empty) bucket.
        assertThat(send("DELETE", "/photos/hello.txt", null).statusCode()).isEqualTo(204);
        assertThat(send("DELETE", "/photos/copy.txt", null).statusCode()).isEqualTo(204);
        assertThat(send("DELETE", "/photos", null).statusCode()).isEqualTo(204);
    }

    @Test
    void conditionalGetAndHeadOverTheRealPipeline() throws Exception {
        assertThat(send("PUT", "/cond", null).statusCode()).isEqualTo(200);
        byte[] data = "conditional candybox".getBytes(StandardCharsets.UTF_8);
        String etag = send("PUT", "/cond/o.txt", data).headers().firstValue("ETag").orElseThrow();
        HttpResponse<String> plainHead = send("HEAD", "/cond/o.txt", null);
        String lastModified = plainHead.headers().firstValue("Last-Modified").orElseThrow();
        String other = "\"00000000000000000000000000000001\"";

        for (String method : new String[] {"GET", "HEAD"}) {
            // 304: validators, no body, and the keep-alive connection stays usable.
            HttpResponse<String> notModified = send(method, "/cond/o.txt", null,
                    "If-None-Match", etag);
            assertThat(notModified.statusCode()).as(method).isEqualTo(304);
            assertThat(notModified.body()).isEmpty();
            assertThat(notModified.headers().firstValue("ETag")).hasValue(etag);
            assertThat(notModified.headers().firstValue("Last-Modified")).hasValue(lastModified);
            assertThat(send(method, "/cond/o.txt", null, "If-Modified-Since", lastModified)
                    .statusCode()).as(method).isEqualTo(304);

            HttpResponse<String> failed = send(method, "/cond/o.txt", null, "If-Match", other);
            assertThat(failed.statusCode()).as(method).isEqualTo(412);
            if (method.equals("GET")) {
                assertThat(failed.body()).contains("<Code>PreconditionFailed</Code>",
                        "<Condition>If-Match</Condition>");
            }
            assertThat(send(method, "/cond/o.txt", null, "If-Unmodified-Since",
                    "Sat, 29 Oct 1994 19:43:31 GMT").statusCode()).as(method).isEqualTo(412);

            HttpResponse<String> ok = send(method, "/cond/o.txt", null, "If-Match", etag);
            assertThat(ok.statusCode()).as(method).isEqualTo(200);
            if (method.equals("GET")) {
                assertThat(ok.body()).isEqualTo("conditional candybox");
            }
        }
        HttpResponse<String> ranged = send("GET", "/cond/o.txt", null, "If-Match", etag,
                "Range", "bytes=0-10");
        assertThat(ranged.statusCode()).isEqualTo(206);
        assertThat(ranged.body()).isEqualTo("conditional");
    }

    @Test
    void delimiterListingEmitsEachCommonPrefixOnceAcrossPagesAndPartitions() throws Exception {
        client.createBox("dirs", 4); // "a/" spans every partition
        for (int i = 0; i < 200; i++) {
            send("PUT", "/dirs/a/" + i, "v".getBytes(StandardCharsets.UTF_8));
        }
        send("PUT", "/dirs/b/1", "v".getBytes(StandardCharsets.UTF_8));
        send("PUT", "/dirs/c", "v".getBytes(StandardCharsets.UTF_8));

        List<String> v2Rows = new ArrayList<>();
        String token = null;
        int pages = 0;
        do {
            String body = send("GET", "/dirs?list-type=2&delimiter=/&max-keys=2"
                    + (token == null ? "" : "&continuation-token=" + token), null).body();
            v2Rows.addAll(rows(body));
            token = body.contains("<NextContinuationToken>")
                    ? between(body, "<NextContinuationToken>", "</NextContinuationToken>") : null;
            pages++;
        } while (token != null);
        assertThat(v2Rows).containsExactly("a/", "b/", "c");
        assertThat(pages).isEqualTo(2);

        List<String> v1Rows = new ArrayList<>();
        String marker = null;
        do {
            String body = send("GET", "/dirs?delimiter=/&max-keys=1"
                    + (marker == null ? "" : "&marker=" + marker), null).body();
            v1Rows.addAll(rows(body));
            marker = body.contains("<NextMarker>") ? between(body, "<NextMarker>", "</NextMarker>") : null;
        } while (marker != null);
        assertThat(v1Rows).containsExactly("a/", "b/", "c");
    }

    /** The listing's common prefixes followed by its keys. */
    private static List<String> rows(String body) {
        List<String> rows = new ArrayList<>();
        Matcher m = Pattern.compile("<CommonPrefixes><Prefix>([^<]*)</Prefix>").matcher(body);
        while (m.find()) {
            rows.add(m.group(1));
        }
        m = Pattern.compile("<Key>([^<]*)</Key>").matcher(body);
        while (m.find()) {
            rows.add(m.group(1));
        }
        return rows;
    }

    private static String between(String s, String open, String close) {
        int from = s.indexOf(open) + open.length();
        return s.substring(from, s.indexOf(close, from));
    }

    @Test
    void getMissingKeyReturnsNoSuchKey() throws Exception {
        send("PUT", "/inbox", null);
        HttpResponse<String> get = send("GET", "/inbox/nope.txt", null);
        assertThat(get.statusCode()).isEqualTo(404);
        assertThat(get.body()).contains("<Code>NoSuchKey</Code>");
    }

    @Test
    void deleteObjectIsIdempotent() throws Exception {
        send("PUT", "/trash", null);
        assertThat(send("DELETE", "/trash/never-existed.txt", null).statusCode()).isEqualTo(204);
    }

    @Test
    void conditionalWritesAreAtomicOnTheOwner() throws Exception {
        send("PUT", "/locks", null);
        // Racing create-only writers: exactly one wins, every other one gets 412.
        int writers = 8;
        var pool = java.util.concurrent.Executors.newFixedThreadPool(writers);
        try {
            List<java.util.concurrent.Future<Integer>> results = new java.util.ArrayList<>();
            for (int i = 0; i < writers; i++) {
                byte[] body = ("writer-" + i).getBytes(StandardCharsets.UTF_8);
                results.add(pool.submit(() -> send("PUT", "/locks/lease", body,
                        "If-None-Match", "*").statusCode()));
            }
            List<Integer> statuses = new java.util.ArrayList<>();
            for (var r : results) {
                statuses.add(r.get());
            }
            assertThat(statuses).containsOnly(200, 412);
            assertThat(statuses.stream().filter(s -> s == 200).count()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        // Compare-and-swap with If-Match; a stale tag fails with S3's message.
        String etag = send("HEAD", "/locks/lease", null).headers().firstValue("ETag").orElseThrow();
        HttpResponse<String> swapped = send("PUT", "/locks/lease",
                "next".getBytes(StandardCharsets.UTF_8), "If-Match", etag);
        assertThat(swapped.statusCode()).isEqualTo(200);
        HttpResponse<String> stale = send("PUT", "/locks/lease",
                "late".getBytes(StandardCharsets.UTF_8), "If-Match", etag);
        assertThat(stale.statusCode()).isEqualTo(412);
        assertThat(stale.body()).contains("<Code>PreconditionFailed</Code>")
                .contains("At least one of the pre-conditions you specified did not hold");
        assertThat(send("PUT", "/locks/absent", "x".getBytes(StandardCharsets.UTF_8),
                "If-Match", etag).statusCode()).isEqualTo(404);

        // Cross-partition copy: the destination owner checks the destination precondition.
        String src = keyInPartition(0, "src");
        String dst = keyInPartition(1, "dst");
        send("PUT", "/locks/" + src, "source".getBytes(StandardCharsets.UTF_8));
        send("PUT", "/locks/" + dst, "target".getBytes(StandardCharsets.UTF_8));
        assertThat(send("PUT", "/locks/" + dst, null, "x-amz-copy-source", "/locks/" + src,
                "If-None-Match", "*").statusCode()).isEqualTo(412);
        assertThat(send("GET", "/locks/" + dst, null).body()).isEqualTo("target");
        String dstTag = send("HEAD", "/locks/" + dst, null).headers().firstValue("ETag").orElseThrow();
        assertThat(send("PUT", "/locks/" + dst, null, "x-amz-copy-source", "/locks/" + src,
                "If-Match", dstTag).statusCode()).isEqualTo(200);
        assertThat(send("GET", "/locks/" + dst, null).body()).isEqualTo("source");

        // Conditional delete: a stale tag never removes the newer object.
        assertThat(send("DELETE", "/locks/" + dst, null, "If-Match", dstTag).statusCode())
                .isEqualTo(412);
        assertThat(send("GET", "/locks/" + dst, null).statusCode()).isEqualTo(200);
    }

    /** A key in {@code partition} of a Box created with the default partition count. */
    private static String keyInPartition(int partition, String tag) {
        int partitions = CandyboxConfig.defaults().partitionsPerBoxDefault();
        for (int i = 0; i < 10_000; i++) {
            String candidate = tag + "-" + i;
            if (me.predatorray.candybox.common.Partitioning.partitionOf(candidate, partitions)
                    == partition) {
                return candidate;
            }
        }
        throw new AssertionError("no key for partition " + partition);
    }

    // ---- helpers ---------------------------------------------------------------------------

    private HttpResponse<String> send(String method, String path, byte[] body, String... headers)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(baseUri + path));
        b.method(method, body == null ? BodyPublishers.noBody() : BodyPublishers.ofByteArray(body));
        for (int i = 0; i + 1 < headers.length; i += 2) {
            b.header(headers[i], headers[i + 1]);
        }
        return http.send(b.build(), BodyHandlers.ofString());
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // best effort
        }
    }
}
