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
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Properties;
import java.util.Random;
import me.predatorray.candybox.bookkeeper.bk.BookKeeperLedgerStore;
import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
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
 * Issue #248 acceptance through the full stack with the default 16 MiB frame: a 100 MiB single
 * PUT and a 64 MiB UploadPart (the Hadoop S3A default part size) round-trip. The test client
 * generates and checks the bytes as streams, so neither it nor the gateway (which streams the
 * bodies to the node in 4 MiB appends, buffering at most about 1 MiB per connection) holds an
 * object in memory.
 */
class S3StreamedUploadIT {

    private static final long MIB = 1L << 20;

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
        store = new BookKeeperLedgerStore(bookKeeper.clientConfiguration(),
                "candybox".getBytes(StandardCharsets.UTF_8));
        nodeCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        node = new CandyboxNode(1, config, store, nodeCoord, SystemClock.INSTANCE, "127.0.0.1:" + nodePort);
        transportServer = new TcpTransportServer(nodePort, node.requestHandler(),
                new me.predatorray.candybox.protocol.FrameCodec());
        transport = new TcpTransport();
        clientCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        client = new CandyboxClient(transport, clientCoord, config);

        Properties props = new Properties();
        props.setProperty("zookeeper.connect", zookeeper.getConnectString());
        props.setProperty("s3.bind", "127.0.0.1:0");
        gateway = new S3Gateway(S3GatewayConfig.fromProperties(props, java.util.Map.of()), client);
        gateway.start();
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

    /** {@code length} deterministic pseudo-random bytes, generated as they are read. */
    private static InputStream generated(long length, long seed) {
        return new InputStream() {
            private final Random random = new Random(seed);
            private final byte[] block = new byte[64 << 10];
            private int blockPos = block.length;
            private long left = length;

            @Override
            public int read() {
                byte[] one = new byte[1];
                return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (left == 0) {
                    return -1;
                }
                if (blockPos == block.length) {
                    random.nextBytes(block);
                    blockPos = 0;
                }
                int n = (int) Math.min(Math.min(len, block.length - blockPos), left);
                System.arraycopy(block, blockPos, b, off, n);
                blockPos += n;
                left -= n;
                return n;
            }
        };
    }

    private static String md5(InputStream in) throws Exception {
        MessageDigest md5 = MessageDigest.getInstance("MD5");
        byte[] buf = new byte[1 << 16];
        int n;
        long total = 0;
        while ((n = in.read(buf)) >= 0) {
            md5.update(buf, 0, n);
            total += n;
        }
        in.close();
        return HexFormat.of().formatHex(md5.digest()) + "/" + total;
    }

    private static HttpResponse<String> put(String path, long length, long seed) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(baseUri + path))
                .PUT(BodyPublishers.fromPublisher(
                        BodyPublishers.ofInputStream(() -> generated(length, seed)), length))
                .build(), BodyHandlers.ofString());
    }

    private static String getMd5(String path) throws Exception {
        HttpResponse<InputStream> get = http.send(HttpRequest.newBuilder(URI.create(baseUri + path))
                .GET().build(), BodyHandlers.ofInputStream());
        assertThat(get.statusCode()).isEqualTo(200);
        return md5(get.body());
    }

    @Test
    void hundredMebibyteSinglePutRoundTrips() throws Exception {
        assertThat(send("PUT", "/stream-put").statusCode()).isEqualTo(200);
        long length = 100 * MIB;
        HttpResponse<String> put = put("/stream-put/big", length, 1);
        assertThat(put.statusCode()).as(put.body()).isEqualTo(200);
        String expected = md5(generated(length, 1));
        String etag = expected.substring(0, expected.indexOf('/'));
        assertThat(put.headers().firstValue("ETag")).hasValue('"' + etag + '"');
        assertThat(send("HEAD", "/stream-put/big").headers().firstValue("Content-Length"))
                .hasValue(Long.toString(length));
        assertThat(getMd5("/stream-put/big")).isEqualTo(expected);
    }

    @Test
    void sixtyFourMebibytePartRoundTrips() throws Exception {
        assertThat(send("PUT", "/stream-part").statusCode()).isEqualTo(200);
        String init = send("POST", "/stream-part/obj?uploads").body();
        String uploadId = init.substring(init.indexOf("<UploadId>") + 10, init.indexOf("</UploadId>"));
        long partSize = 64 * MIB;
        HttpResponse<String> part1 = put("/stream-part/obj?partNumber=1&uploadId=" + uploadId,
                partSize, 2);
        assertThat(part1.statusCode()).as(part1.body()).isEqualTo(200);
        String part1Md5 = md5(generated(partSize, 2));
        assertThat(part1.headers().firstValue("ETag"))
                .hasValue('"' + part1Md5.substring(0, part1Md5.indexOf('/')) + '"');
        HttpResponse<String> part2 = put("/stream-part/obj?partNumber=2&uploadId=" + uploadId,
                MIB, 3);
        assertThat(part2.statusCode()).isEqualTo(200);

        String complete = "<CompleteMultipartUpload>"
                + "<Part><PartNumber>1</PartNumber><ETag>" + part1.headers().firstValue("ETag").orElseThrow()
                + "</ETag></Part><Part><PartNumber>2</PartNumber><ETag>"
                + part2.headers().firstValue("ETag").orElseThrow() + "</ETag></Part>"
                + "</CompleteMultipartUpload>";
        HttpResponse<String> done = http.send(HttpRequest.newBuilder(URI.create(baseUri
                        + "/stream-part/obj?uploadId=" + uploadId))
                .POST(BodyPublishers.ofString(complete)).build(), BodyHandlers.ofString());
        assertThat(done.statusCode()).as(done.body()).isEqualTo(200);

        MessageDigest whole = MessageDigest.getInstance("MD5");
        for (InputStream in : new InputStream[]{generated(partSize, 2), generated(MIB, 3)}) {
            byte[] buf = new byte[1 << 16];
            int n;
            while ((n = in.read(buf)) >= 0) {
                whole.update(buf, 0, n);
            }
        }
        assertThat(getMd5("/stream-part/obj"))
                .isEqualTo(HexFormat.of().formatHex(whole.digest()) + "/" + (partSize + MIB));
    }

    private static HttpResponse<String> send(String method, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(baseUri + path))
                .method(method, BodyPublishers.noBody()).build(), BodyHandlers.ofString());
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
