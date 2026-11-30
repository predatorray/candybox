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
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The gateway does not implement server-side encryption, so requests that ask for it must fail
 * explicitly and store nothing rather than answer 200 with plaintext data at rest (#249).
 */
class S3EncryptionTest {

    private static final byte[] DATA = "secret".getBytes(StandardCharsets.UTF_8);
    private static final String SSE_C_KEY = "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";

    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void createBucket() {
        assertThat(exchange(HttpMethod.PUT, "/photos", new byte[0], null).status).isEqualTo(200);
        store.putCandy("photos", "plain.txt", DATA, "text/plain", Map.of());
    }

    @ParameterizedTest
    @ValueSource(strings = {"AES256", "aws:kms", "aws:kms:dsse"})
    void putObjectWithSseIsNotImplementedAndStoresNothing(String algorithm) {
        Response r = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA,
                h -> h.set("x-amz-server-side-encryption", algorithm));
        assertThat(r.status).isEqualTo(501);
        assertThat(r.body).contains("<Code>NotImplemented</Code>");
        assertNotStored("enc.txt");
    }

    @ParameterizedTest
    @ValueSource(strings = {"aws:kms", "aws:kms:dsse"})
    void sseKmsWithKeyIdIsNotImplemented(String algorithm) {
        Response r = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA, h -> {
            h.set("x-amz-server-side-encryption", algorithm);
            h.set("x-amz-server-side-encryption-aws-kms-key-id", "alias/test");
            h.set("x-amz-server-side-encryption-bucket-key-enabled", "true");
        });
        assertThat(r.status).isEqualTo(501);
        assertNotStored("enc.txt");
    }

    /** KMS parameters without {@code x-amz-server-side-encryption: aws:kms} are malformed. */
    @ParameterizedTest
    @ValueSource(strings = {"x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-server-side-encryption-context", "X-Amz-Server-Side-Encryption-Bucket-Key-Enabled"})
    void sseKmsCompanionHeadersWithoutKmsAreInvalidArgument(String header) {
        Response alone = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA, h -> h.set(header, "true"));
        assertThat(alone.status).isEqualTo(400);
        assertThat(alone.body).contains("<Code>InvalidArgument</Code>");
        Response withAes = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA, h -> {
            h.set("x-amz-server-side-encryption", "AES256");
            h.set(header, "true");
        });
        assertThat(withAes.status).isEqualTo(400);
        assertNotStored("enc.txt");
    }

    @Test
    void bucketKeyDisabledAloneRequestsNothing() {
        Response r = exchange(HttpMethod.PUT, "/photos/plain2.txt", DATA,
                h -> h.set("x-amz-server-side-encryption-bucket-key-enabled", "false"));
        assertThat(r.status).isEqualTo(200);
        Response withAes = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA, h -> {
            h.set("x-amz-server-side-encryption", "AES256");
            h.set("x-amz-server-side-encryption-bucket-key-enabled", "false");
        });
        assertThat(withAes.status).isEqualTo(501);
        assertNotStored("enc.txt");
    }

    @Test
    void unknownSseAlgorithmIsInvalidArgument() {
        Response r = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA,
                h -> h.set("x-amz-server-side-encryption", "rot13"));
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>InvalidArgument</Code>");
        assertNotStored("enc.txt");
    }

    @Test
    void copyObjectWithSseIsNotImplementedAndCreatesNoDestination() {
        Response r = exchange(HttpMethod.PUT, "/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/plain.txt");
            h.set("x-amz-server-side-encryption", "aws:kms");
            h.set("x-amz-server-side-encryption-aws-kms-key-id", "alias/test");
        });
        assertThat(r.status).isEqualTo(501);
        assertNotStored("copy.txt");
    }

    @Test
    void createMultipartUploadWithSseIsNotImplementedAndStartsNoUpload() {
        Response r = exchange(HttpMethod.POST, "/photos/big.bin?uploads", new byte[0],
                h -> h.set("x-amz-server-side-encryption", "AES256"));
        assertThat(r.status).isEqualTo(501);
        assertThat(exchange(HttpMethod.GET, "/photos?uploads", null, null).body)
                .doesNotContain("<UploadId>");
    }

    @Test
    void putObjectWithSseCIsRejectedAndStoresNothing() {
        Response r = exchange(HttpMethod.PUT, "/photos/enc.txt", DATA, this::sseC);
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>InvalidArgument</Code>");
        assertNotStored("enc.txt");
    }

    @Test
    void readsSupplyingSseCKeyAreRejected() {
        Response get = exchange(HttpMethod.GET, "/photos/plain.txt", null, this::sseC);
        assertThat(get.status).isEqualTo(400);
        assertThat(get.body).contains("<Code>InvalidArgument</Code>").doesNotContain("secret");
        assertThat(exchange(HttpMethod.HEAD, "/photos/plain.txt", null, this::sseC).status)
                .isEqualTo(400);
    }

    @Test
    void copyFromSseCSourceIsRejected() {
        Response r = exchange(HttpMethod.PUT, "/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/plain.txt");
            h.set("x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256");
            h.set("x-amz-copy-source-server-side-encryption-customer-key", SSE_C_KEY);
        });
        assertThat(r.status).isEqualTo(400);
        assertNotStored("copy.txt");
    }

    @Test
    void multipartWithSseCIsRejected() {
        assertThat(exchange(HttpMethod.POST, "/photos/big.bin?uploads", new byte[0], this::sseC)
                .status).isEqualTo(400);

        Response create = exchange(HttpMethod.POST, "/photos/big.bin?uploads", new byte[0], null);
        String uploadId = create.body.substring(create.body.indexOf("<UploadId>") + 10,
                create.body.indexOf("</UploadId>"));
        Response part = exchange(HttpMethod.PUT,
                "/photos/big.bin?partNumber=1&uploadId=" + uploadId, DATA, this::sseC);
        assertThat(part.status).isEqualTo(400);
        assertThat(exchange(HttpMethod.GET, "/photos/big.bin?uploadId=" + uploadId, null, null).body)
                .doesNotContain("<Part>");
    }

    @Test
    void requestsWithoutSseHeadersAreUnaffected() {
        assertThat(exchange(HttpMethod.PUT, "/photos/new.txt", DATA, null).status).isEqualTo(200);
        assertThat(exchange(HttpMethod.GET, "/photos/new.txt", null, null).body).isEqualTo("secret");
    }

    private void sseC(HttpHeaders h) {
        h.set("x-amz-server-side-encryption-customer-algorithm", "AES256");
        h.set("x-amz-server-side-encryption-customer-key", SSE_C_KEY);
        h.set("x-amz-server-side-encryption-customer-key-MD5", "ZmFrZQ==");
    }

    private void assertNotStored(String key) {
        assertThat(exchange(HttpMethod.HEAD, "/photos/" + key, null, null).status).isEqualTo(404);
    }

    // ---- harness ---------------------------------------------------------------------------

    private static S3GatewayConfig config() {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        return S3GatewayConfig.fromProperties(p, Map.of());
    }

    private Response exchange(HttpMethod method, String uri, byte[] body, Consumer<HttpHeaders> headers) {
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store, config()));
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri,
                body == null ? Unpooled.EMPTY_BUFFER : Unpooled.wrappedBuffer(body));
        if (headers != null) {
            headers.accept(request.headers());
        }
        channel.writeInbound(request);
        FullHttpResponse response = channel.readOutbound();
        Response captured = new Response(response.status().code(),
                response.content().toString(StandardCharsets.UTF_8));
        response.release();
        channel.finishAndReleaseAll();
        return captured;
    }

    private record Response(int status, String body) {
    }
}
