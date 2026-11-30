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

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import me.predatorray.candybox.s3.S3Checksums.Algorithm;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Request-integrity headers on uploads, through the gateway handler (issue #245). */
class S3ChecksumUploadTest {

    private static final byte[] DATA = "the real object bytes".getBytes(StandardCharsets.UTF_8);
    private static final byte[] TAMPERED = "tampered".getBytes(StandardCharsets.UTF_8);

    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void createBucket() {
        assertThat(exchange(HttpMethod.PUT, "/b", new byte[0], Map.of()).status()).isEqualTo(200);
    }

    @Test
    void putWithMismatchedContentMd5IsBadDigestAndNotStored() {
        Response r = exchange(HttpMethod.PUT, "/b/k", TAMPERED,
                Map.of("Content-MD5", S3ChecksumsTest.md5(DATA)));
        assertError(r, 400, "BadDigest");
        assertNotStored("k");

        assertError(exchange(HttpMethod.PUT, "/b/k", DATA, Map.of("Content-MD5", "bogus")),
                400, "InvalidDigest");
        assertNotStored("k");

        assertThat(exchange(HttpMethod.PUT, "/b/k", DATA,
                Map.of("Content-MD5", S3ChecksumsTest.md5(DATA))).status()).isEqualTo(200);
        assertThat(store.getCandy("b", "k")).isEqualTo(DATA);
    }

    @Test
    void putWithMismatchedChecksumHeaderIsBadDigestAndNotStored() {
        for (Algorithm algorithm : Algorithm.values()) {
            Response r = exchange(HttpMethod.PUT, "/b/k", TAMPERED,
                    Map.of(algorithm.headerName(), algorithm.compute(DATA)));
            assertError(r, 400, "BadDigest");
            assertThat(r.body()).contains("The " + algorithm.name()
                    + " you specified did not match the calculated checksum.");
            assertNotStored("k");
        }
        assertError(exchange(HttpMethod.PUT, "/b/k", DATA, Map.of("x-amz-checksum-crc32c", "AAAA")),
                400, "InvalidRequest");
        assertNotStored("k");
    }

    @Test
    void putWithMatchingChecksumHeaderEchoesIt() {
        for (Algorithm algorithm : Algorithm.values()) {
            String value = algorithm.compute(DATA);
            Response r = exchange(HttpMethod.PUT, "/b/" + algorithm, DATA,
                    Map.of(algorithm.headerName(), value,
                            "x-amz-sdk-checksum-algorithm", algorithm.name()));
            assertThat(r.status()).isEqualTo(200);
            assertThat(r.headers().get(algorithm.headerName())).isEqualTo(value);
            assertThat(store.getCandy("b", algorithm.toString())).isEqualTo(DATA);
        }
        // Without any checksum request, nothing is echoed.
        Response plain = exchange(HttpMethod.PUT, "/b/plain", DATA, Map.of());
        assertThat(plain.headers().names()).noneMatch(n -> n.toLowerCase().startsWith("x-amz-checksum-"));
    }

    @Test
    void unsignedChunkedTrailerIsVerifiedAndEchoed() {
        String crc = Algorithm.CRC64NVME.compute(DATA);
        Map<String, String> headers = Map.of("Content-Encoding", "aws-chunked",
                "x-amz-content-sha256", SigV4.STREAMING_UNSIGNED_TRAILER,
                "x-amz-trailer", "x-amz-checksum-crc64nvme",
                "x-amz-sdk-checksum-algorithm", "CRC64NVME");
        assertError(exchange(HttpMethod.PUT, "/b/k", chunked(TAMPERED, crc), headers), 400, "BadDigest");
        assertNotStored("k");

        Response ok = exchange(HttpMethod.PUT, "/b/k", chunked(DATA, crc), headers);
        assertThat(ok.status()).isEqualTo(200);
        assertThat(ok.headers().get("x-amz-checksum-crc64nvme")).isEqualTo(crc);
        assertThat(store.getCandy("b", "k")).isEqualTo(DATA);
    }

    @Test
    void declaredTrailerThatIsMissingIsRejectedAndNotEchoed() {
        String framed = Integer.toHexString(DATA.length) + "\r\n"
                + new String(DATA, StandardCharsets.ISO_8859_1) + "\r\n0\r\n\r\n";
        Response r = exchange(HttpMethod.PUT, "/b/k", framed.getBytes(StandardCharsets.ISO_8859_1),
                Map.of("Content-Encoding", "aws-chunked",
                        "x-amz-content-sha256", SigV4.STREAMING_UNSIGNED_TRAILER,
                        "x-amz-trailer", "x-amz-checksum-crc32c"));
        assertError(r, 400, "InvalidRequest");
        assertThat(r.headers().contains("x-amz-checksum-crc32c")).isFalse();
        assertNotStored("k");

        assertError(exchange(HttpMethod.PUT, "/b/k", DATA,
                Map.of("x-amz-sdk-checksum-algorithm", "SHA256")), 400, "InvalidRequest");
        assertNotStored("k");
    }

    @Test
    void uploadPartVerifiesAndEchoesChecksumsAndCompleteChecksPartCrc32c() {
        String upload = element(exchange(HttpMethod.POST, "/b/obj?uploads", new byte[0],
                Map.of("x-amz-checksum-algorithm", "CRC32C")).body(), "UploadId");
        String partUri = "/b/obj?partNumber=1&uploadId=" + upload;
        String crc = Algorithm.CRC32C.compute(DATA);

        assertError(exchange(HttpMethod.PUT, partUri, TAMPERED, Map.of("x-amz-checksum-crc32c", crc)),
                400, "BadDigest");
        assertError(exchange(HttpMethod.PUT, partUri, TAMPERED,
                Map.of("Content-MD5", S3ChecksumsTest.md5(DATA))), 400, "BadDigest");
        assertThat(exchange(HttpMethod.GET, "/b/obj?uploadId=" + upload, new byte[0], Map.of()).body())
                .doesNotContain("<Part>");

        Response part = exchange(HttpMethod.PUT, partUri, DATA, Map.of("x-amz-checksum-crc32c", crc));
        assertThat(part.status()).isEqualTo(200);
        assertThat(part.headers().get("x-amz-checksum-crc32c")).isEqualTo(crc);
        String etag = part.headers().get("ETag");

        String wrongCrc = Algorithm.CRC32C.compute(TAMPERED);
        assertError(exchange(HttpMethod.POST, "/b/obj?uploadId=" + upload,
                completion(etag, wrongCrc), Map.of()), 400, "InvalidPart");
        assertError(exchange(HttpMethod.POST, "/b/obj?uploadId=" + upload,
                completion(etag, "AA=="), Map.of()), 400, "InvalidRequest");
        assertNotStored("obj");

        assertThat(exchange(HttpMethod.POST, "/b/obj?uploadId=" + upload,
                completion(etag, crc), Map.of()).status()).isEqualTo(200);
        assertThat(store.getCandy("b", "obj")).isEqualTo(DATA);
    }

    @Test
    void deleteObjectsVerifiesContentMd5() {
        exchange(HttpMethod.PUT, "/b/k", DATA, Map.of());
        byte[] body = "<Delete><Object><Key>k</Key></Object></Delete>".getBytes(StandardCharsets.UTF_8);
        assertError(exchange(HttpMethod.POST, "/b?delete", body,
                Map.of("Content-MD5", S3ChecksumsTest.md5(TAMPERED))), 400, "BadDigest");
        assertThat(store.getCandy("b", "k")).isEqualTo(DATA);
        assertThat(exchange(HttpMethod.POST, "/b?delete", body,
                Map.of("Content-MD5", S3ChecksumsTest.md5(body))).status()).isEqualTo(200);
    }

    private static byte[] completion(String etag, String crc32c) {
        return ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + etag
                + "</ETag><ChecksumCRC32C>" + crc32c + "</ChecksumCRC32C></Part>"
                + "</CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] chunked(byte[] payload, String crc64) {
        String framed = Integer.toHexString(payload.length) + "\r\n"
                + new String(payload, StandardCharsets.ISO_8859_1) + "\r\n0\r\n"
                + "x-amz-checksum-crc64nvme:" + crc64 + "\r\n\r\n";
        return framed.getBytes(StandardCharsets.ISO_8859_1);
    }

    private void assertNotStored(String key) {
        assertThat(exchange(HttpMethod.HEAD, "/b/" + key, new byte[0], Map.of()).status()).isEqualTo(404);
    }

    private static void assertError(Response r, int status, String code) {
        assertThat(r.status()).isEqualTo(status);
        assertThat(r.body()).contains("<Code>" + code + "</Code>");
    }

    private static String element(String xml, String name) {
        int start = xml.indexOf("<" + name + ">") + name.length() + 2;
        return xml.substring(start, xml.indexOf("</" + name + ">", start));
    }

    private Response exchange(HttpMethod method, String uri, byte[] body, Map<String, String> headers) {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        EmbeddedChannel channel = new EmbeddedChannel(
                new S3Handler(store, S3GatewayConfig.fromProperties(p, Map.of())));
        try {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method,
                    uri, Unpooled.wrappedBuffer(body));
            headers.forEach(request.headers()::set);
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            try {
                return new Response(response.status().code(),
                        response.content().toString(StandardCharsets.UTF_8), response.headers().copy());
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private record Response(int status, String body, HttpHeaders headers) {
    }
}
