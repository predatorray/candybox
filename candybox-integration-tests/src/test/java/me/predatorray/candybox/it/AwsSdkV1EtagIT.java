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

import com.amazonaws.ClientConfiguration;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.AnonymousAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.CompleteMultipartUploadRequest;
import com.amazonaws.services.s3.model.CompleteMultipartUploadResult;
import com.amazonaws.services.s3.model.InitiateMultipartUploadRequest;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.PartETag;
import com.amazonaws.services.s3.model.PutObjectResult;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.UploadPartRequest;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import me.predatorray.candybox.bookkeeper.bk.BookKeeperLedgerStore;
import me.predatorray.candybox.client.CandyboxClient;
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
 * AWS SDK for Java v1 against the full stack (embedded BookKeeper and ZooKeeper, a real node, the
 * gateway). SDK v1 computes the MD5 of every single-part upload and of every non-ranged download of
 * a single-part object and throws {@code SdkClientException} ("Unable to verify integrity of data
 * upload/download") unless it matches the returned ETag, so these calls only succeed with MD5 ETags.
 */
class AwsSdkV1EtagIT {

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
    private static AmazonS3 s3;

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
        transportServer = new TcpTransportServer(nodePort, node.requestHandler(), new FrameCodec());
        transport = new TcpTransport();
        clientCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        client = new CandyboxClient(transport, clientCoord, config);

        Properties props = new Properties();
        props.setProperty("zookeeper.connect", zookeeper.getConnectString());
        props.setProperty("s3.bind", "127.0.0.1:0");
        gateway = new S3Gateway(S3GatewayConfig.fromProperties(props, Map.of()), client);
        gateway.start();

        s3 = AmazonS3ClientBuilder.standard()
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(
                        "http://127.0.0.1:" + gateway.port(), "us-east-1"))
                .withPathStyleAccessEnabled(true)
                .withCredentials(new AWSStaticCredentialsProvider(new AnonymousAWSCredentials()))
                .withClientConfiguration(new ClientConfiguration().withMaxErrorRetry(0))
                .build();
    }

    @AfterAll
    static void stop() throws Exception {
        if (s3 != null) {
            s3.shutdown();
        }
        for (AutoCloseable c : new AutoCloseable[] {gateway, client, transport, transportServer, node,
                nodeCoord, clientCoord, store, zookeeper, bookKeeper}) {
            if (c != null) {
                try {
                    c.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
        }
    }

    @Test
    void putObjectAndGetObjectPassTheSdkMd5Checks() throws Exception {
        s3.createBucket("sdkv1");
        byte[] data = "hello from aws sdk v1".getBytes(StandardCharsets.UTF_8);
        ObjectMetadata meta = new ObjectMetadata();
        meta.setContentLength(data.length);
        meta.setContentType("text/plain");
        PutObjectResult put = s3.putObject("sdkv1", "hello.txt", new ByteArrayInputStream(data), meta);
        assertThat(put.getETag()).isEqualTo(md5Hex(data));

        try (S3Object object = s3.getObject("sdkv1", "hello.txt")) {
            assertThat(object.getObjectMetadata().getETag()).isEqualTo(md5Hex(data));
            assertThat(readAll(object.getObjectContent())).isEqualTo(data);
        }
        assertThat(s3.getObjectMetadata("sdkv1", "hello.txt").getETag()).isEqualTo(md5Hex(data));
        assertThat(s3.listObjectsV2("sdkv1").getObjectSummaries())
                .extracting(o -> o.getETag()).containsExactly(md5Hex(data));
        // A zero-copy copy of a single-part object has the same bytes, so the same MD5 ETag.
        assertThat(s3.copyObject("sdkv1", "hello.txt", "sdkv1", "copy.txt").getETag())
                .isEqualTo(md5Hex(data));
    }

    @Test
    void standardObjectHeadersAndResponseOverridesThroughTheSdk() throws Exception {
        s3.createBucket("sdkv1-hdr");
        ObjectMetadata meta = new ObjectMetadata();
        meta.setContentType("text/plain");
        meta.setCacheControl("max-age=60");
        meta.setContentDisposition("attachment; filename=\"a b.txt\"");
        meta.setContentLanguage("en-US");
        meta.setHttpExpiresDate(new java.util.Date(2_000_000_000_000L));
        byte[] data = "headers".getBytes(StandardCharsets.UTF_8);
        meta.setContentLength(data.length);
        s3.putObject("sdkv1-hdr", "doc", new ByteArrayInputStream(data), meta);

        ObjectMetadata head = s3.getObjectMetadata("sdkv1-hdr", "doc");
        assertThat(head.getCacheControl()).isEqualTo("max-age=60");
        assertThat(head.getContentDisposition()).isEqualTo("attachment; filename=\"a b.txt\"");
        assertThat(head.getContentLanguage()).isEqualTo("en-US");
        assertThat(head.getHttpExpiresDate()).isEqualTo(new java.util.Date(2_000_000_000_000L));

        // GetObject response overrides change the response, not the object.
        com.amazonaws.services.s3.model.GetObjectRequest get =
                new com.amazonaws.services.s3.model.GetObjectRequest("sdkv1-hdr", "doc")
                        .withResponseHeaders(new com.amazonaws.services.s3.model.ResponseHeaderOverrides()
                                .withContentDisposition("inline").withCacheControl("no-store"));
        try (S3Object object = s3.getObject(get)) {
            assertThat(object.getObjectMetadata().getContentDisposition()).isEqualTo("inline");
            assertThat(object.getObjectMetadata().getCacheControl()).isEqualTo("no-store");
            assertThat(object.getObjectContent().readAllBytes()).isEqualTo(data);
        }

        // COPY keeps the headers (they survive the real BookKeeper-backed locator); REPLACE takes
        // the new metadata's.
        s3.copyObject("sdkv1-hdr", "doc", "sdkv1-hdr", "copy");
        assertThat(s3.getObjectMetadata("sdkv1-hdr", "copy").getContentLanguage()).isEqualTo("en-US");
        ObjectMetadata replacement = new ObjectMetadata();
        replacement.setContentLanguage("fr");
        s3.copyObject(new com.amazonaws.services.s3.model.CopyObjectRequest("sdkv1-hdr", "doc",
                "sdkv1-hdr", "doc").withNewObjectMetadata(replacement));
        ObjectMetadata replaced = s3.getObjectMetadata("sdkv1-hdr", "doc");
        assertThat(replaced.getContentLanguage()).isEqualTo("fr");
        assertThat(replaced.getCacheControl()).isNull();

        // Multipart: the headers given at initiation land on the completed object.
        ObjectMetadata mpMeta = new ObjectMetadata();
        mpMeta.setContentDisposition("attachment");
        String uploadId = s3.initiateMultipartUpload(
                new InitiateMultipartUploadRequest("sdkv1-hdr", "mp", mpMeta)).getUploadId();
        PartETag part = s3.uploadPart(new UploadPartRequest().withBucketName("sdkv1-hdr")
                .withKey("mp").withUploadId(uploadId).withPartNumber(1)
                .withInputStream(new ByteArrayInputStream(data)).withPartSize(data.length))
                .getPartETag();
        s3.completeMultipartUpload(new CompleteMultipartUploadRequest("sdkv1-hdr", "mp", uploadId,
                List.of(part)));
        assertThat(s3.getObjectMetadata("sdkv1-hdr", "mp").getContentDisposition())
                .isEqualTo("attachment");
    }

    @Test
    void multipartUploadReturnsTheAwsCompositeEtag() throws Exception {
        s3.createBucket("sdkv1-mp");
        byte[] first = new byte[5 * 1024 * 1024];
        new Random(7).nextBytes(first);
        byte[] second = "tail".getBytes(StandardCharsets.UTF_8);
        String uploadId = s3.initiateMultipartUpload(
                new InitiateMultipartUploadRequest("sdkv1-mp", "big.bin")).getUploadId();
        // SDK v1 also checks each UploadPart response's ETag against the part's MD5.
        PartETag p1 = s3.uploadPart(part(uploadId, 1, first)).getPartETag();
        PartETag p2 = s3.uploadPart(part(uploadId, 2, second)).getPartETag();
        assertThat(p1.getETag()).isEqualTo(md5Hex(first));
        assertThat(p2.getETag()).isEqualTo(md5Hex(second));

        CompleteMultipartUploadResult done = s3.completeMultipartUpload(
                new CompleteMultipartUploadRequest("sdkv1-mp", "big.bin", uploadId, List.of(p1, p2)));
        MessageDigest outer = MessageDigest.getInstance("MD5");
        outer.update(MessageDigest.getInstance("MD5").digest(first));
        outer.update(MessageDigest.getInstance("MD5").digest(second));
        String expected = HexFormat.of().formatHex(outer.digest()) + "-2";
        assertThat(done.getETag()).isEqualTo(expected);
        assertThat(s3.getObjectMetadata("sdkv1-mp", "big.bin").getETag()).isEqualTo(expected);
        try (S3Object object = s3.getObject("sdkv1-mp", "big.bin")) {
            assertThat(readAll(object.getObjectContent())).hasSize(first.length + second.length);
        }
    }

    private static UploadPartRequest part(String uploadId, int number, byte[] bytes) {
        return new UploadPartRequest().withBucketName("sdkv1-mp").withKey("big.bin")
                .withUploadId(uploadId).withPartNumber(number)
                .withInputStream(new ByteArrayInputStream(bytes)).withPartSize(bytes.length);
    }

    private static String md5Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
    }

    private static byte[] readAll(InputStream in) throws IOException {
        return in.readAllBytes();
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    void objectTaggingThroughTheSdk() {
        s3.createBucket("sdkv1-tags");
        com.amazonaws.services.s3.model.ObjectTagging tags =
                new com.amazonaws.services.s3.model.ObjectTagging(List.of(
                        new com.amazonaws.services.s3.model.Tag("team", "s3"),
                        new com.amazonaws.services.s3.model.Tag("env", "dev test")));
        byte[] data = "tagged".getBytes(StandardCharsets.UTF_8);
        ObjectMetadata meta = new ObjectMetadata();
        meta.setContentLength(data.length);
        s3.putObject(new com.amazonaws.services.s3.model.PutObjectRequest("sdkv1-tags", "obj",
                new ByteArrayInputStream(data), meta).withTagging(tags));
        String etag = s3.getObjectMetadata("sdkv1-tags", "obj").getETag();
        java.util.Date modified = s3.getObjectMetadata("sdkv1-tags", "obj").getLastModified();
        assertThat(tagMap("obj")).isEqualTo(Map.of("team", "s3", "env", "dev test"));
        assertThat(s3.getObjectMetadata("sdkv1-tags", "obj").getRawMetadataValue(
                "x-amz-tagging-count")).isEqualTo("2");

        // PutObjectTagging replaces the set without changing the ETag or Last-Modified.
        s3.setObjectTagging(new com.amazonaws.services.s3.model.SetObjectTaggingRequest(
                "sdkv1-tags", "obj", new com.amazonaws.services.s3.model.ObjectTagging(List.of(
                        new com.amazonaws.services.s3.model.Tag("k", "v")))));
        assertThat(tagMap("obj")).isEqualTo(Map.of("k", "v"));
        assertThat(s3.getObjectMetadata("sdkv1-tags", "obj").getETag()).isEqualTo(etag);
        assertThat(s3.getObjectMetadata("sdkv1-tags", "obj").getLastModified()).isEqualTo(modified);

        // Copies across every partition: COPY keeps the tags, REPLACE takes the request's.
        for (int i = 0; i < 8; i++) {
            s3.copyObject("sdkv1-tags", "obj", "sdkv1-tags", "copy-" + i);
            assertThat(tagMap("copy-" + i)).isEqualTo(Map.of("k", "v"));
            s3.copyObject(new com.amazonaws.services.s3.model.CopyObjectRequest("sdkv1-tags", "obj",
                    "sdkv1-tags", "retag-" + i).withNewObjectTagging(
                    new com.amazonaws.services.s3.model.ObjectTagging(List.of(
                            new com.amazonaws.services.s3.model.Tag("n", String.valueOf(i))))));
            assertThat(tagMap("retag-" + i)).isEqualTo(Map.of("n", String.valueOf(i)));
        }

        // Multipart: tags given at initiation land on the completed object.
        String uploadId = s3.initiateMultipartUpload(
                new InitiateMultipartUploadRequest("sdkv1-tags", "mp").withTagging(tags))
                .getUploadId();
        PartETag part = s3.uploadPart(new UploadPartRequest().withBucketName("sdkv1-tags")
                .withKey("mp").withUploadId(uploadId).withPartNumber(1)
                .withInputStream(new ByteArrayInputStream(data)).withPartSize(data.length))
                .getPartETag();
        s3.completeMultipartUpload(new CompleteMultipartUploadRequest("sdkv1-tags", "mp",
                uploadId, List.of(part)));
        assertThat(tagMap("mp")).isEqualTo(Map.of("team", "s3", "env", "dev test"));

        s3.deleteObjectTagging(new com.amazonaws.services.s3.model.DeleteObjectTaggingRequest(
                "sdkv1-tags", "mp"));
        assertThat(tagMap("mp")).isEmpty();
    }

    private static Map<String, String> tagMap(String key) {
        Map<String, String> out = new java.util.HashMap<>();
        for (com.amazonaws.services.s3.model.Tag tag : s3.getObjectTagging(
                new com.amazonaws.services.s3.model.GetObjectTaggingRequest("sdkv1-tags", key))
                .getTagSet()) {
            out.put(tag.getKey(), tag.getValue());
        }
        return out;
    }
}
