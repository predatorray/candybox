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
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Conditional GetObject / HeadObject through the handler: 200/206, 304 and 412 responses. */
class S3ConditionalGetTest {

    private static final String DATA = "hello conditional candybox";
    private static final String OTHER_ETAG = "\"00000000000000000000000000000001\"";

    private final FakeCandyStore store = new FakeCandyStore();
    private String etag;
    private String lastModified;
    private Instant lastModifiedInstant;

    @BeforeEach
    void setUp() {
        store.createBox("b");
        store.putCandy("b", "k", DATA.getBytes(StandardCharsets.UTF_8), "text/plain",
                Map.of("owner", "alice"));
        Response head = exchange(HttpMethod.HEAD, "/b/k", null);
        etag = head.header(HttpHeaderNames.ETAG);
        lastModified = head.header(HttpHeaderNames.LAST_MODIFIED);
        lastModifiedInstant = DateTimeFormatter.RFC_1123_DATE_TIME.parse(lastModified, Instant::from);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifMatchMismatchReturns412PreconditionFailed(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-Match", OTHER_ETAG));
        assertThat(r.status).isEqualTo(412);
        if (method.equals("GET")) {
            assertThat(r.body).contains("<Code>PreconditionFailed</Code>",
                    "<Condition>If-Match</Condition>");
        } else {
            assertThat(r.body).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifMatchWithTheCurrentEtagServesTheObject(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k", h -> h.set("If-Match", etag));
        assertThat(r.status).isEqualTo(200);
        assertThat(r.etag()).isEqualTo(etag);
        assertThat(r.header(HttpHeaderNames.CONTENT_LENGTH)).isEqualTo(Integer.toString(DATA.length()));
        if (method.equals("GET")) {
            assertThat(r.body).isEqualTo(DATA);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifNoneMatchWithTheCurrentEtagReturns304WithValidatorsAndNoBody(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k", h -> h.set("If-None-Match", etag));
        assertNotModified(r);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifNoneMatchWithAnotherEtagServesTheObject(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-None-Match", OTHER_ETAG));
        assertThat(r.status).isEqualTo(200);
        assertThat(r.etag()).isEqualTo(etag);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifModifiedSinceLastModifiedReturns304(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-Modified-Since", lastModified));
        assertNotModified(r);
        Response older = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-Modified-Since", date(lastModifiedInstant.minusSeconds(1))));
        assertThat(older.status).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD"})
    void ifUnmodifiedSinceBeforeLastModifiedReturns412(String method) {
        Response r = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-Unmodified-Since", date(lastModifiedInstant.minusSeconds(36_000))));
        assertThat(r.status).isEqualTo(412);
        if (method.equals("GET")) {
            assertThat(r.body).contains("<Code>PreconditionFailed</Code>",
                    "<Condition>If-Unmodified-Since</Condition>");
        }
        Response at = exchange(HttpMethod.valueOf(method), "/b/k",
                h -> h.set("If-Unmodified-Since", lastModified));
        assertThat(at.status).isEqualTo(200);
    }

    @Test
    void ifMatchTrueAndIfUnmodifiedSinceFalseReturns200() {
        Response r = exchange(HttpMethod.GET, "/b/k", h -> h.set("If-Match", etag)
                .set("If-Unmodified-Since", date(lastModifiedInstant.minusSeconds(60))));
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).isEqualTo(DATA);
    }

    @Test
    void ifNoneMatchFalseAndIfModifiedSinceTrueReturns304() {
        Response r = exchange(HttpMethod.GET, "/b/k", h -> h.set("If-None-Match", etag)
                .set("If-Modified-Since", date(lastModifiedInstant.minusSeconds(60))));
        assertNotModified(r);
    }

    @Test
    void rangedGetHonoursIfMatch() {
        Response ok = exchange(HttpMethod.GET, "/b/k",
                h -> h.set("If-Match", etag).set(HttpHeaderNames.RANGE, "bytes=0-4"));
        assertThat(ok.status).isEqualTo(206);
        assertThat(ok.body).isEqualTo("hello");
        assertThat(ok.etag()).isEqualTo(etag);

        Response failed = exchange(HttpMethod.GET, "/b/k",
                h -> h.set("If-Match", OTHER_ETAG).set(HttpHeaderNames.RANGE, "bytes=0-4"));
        assertThat(failed.status).isEqualTo(412);
    }

    @Test
    void rangedGetWithMatchingIfNoneMatchReturns304() {
        Response r = exchange(HttpMethod.GET, "/b/k",
                h -> h.set("If-None-Match", etag).set(HttpHeaderNames.RANGE, "bytes=0-4"));
        assertNotModified(r);
    }

    @ParameterizedTest
    @ValueSource(strings = {"bytes=1000-2000", "bytes=-0", "bytes=0-1,3-4"})
    void preconditionsAreEvaluatedBeforeTheRange(String range) {
        Response failed = exchange(HttpMethod.GET, "/b/k",
                h -> h.set("If-Match", OTHER_ETAG).set(HttpHeaderNames.RANGE, range));
        assertThat(failed.status).isEqualTo(412);
        Response notModified = exchange(HttpMethod.GET, "/b/k",
                h -> h.set("If-None-Match", etag).set(HttpHeaderNames.RANGE, range));
        assertNotModified(notModified);
    }

    @Test
    void missingObjectIsStill404() {
        Response r = exchange(HttpMethod.GET, "/b/missing", h -> h.set("If-Match", "*"));
        assertThat(r.status).isEqualTo(404);
        assertThat(r.body).contains("<Code>NoSuchKey</Code>");
    }

    @Test
    void multipartObjectComparesAgainstItsPartCountEtag() {
        String uploadId = store.createMultipartUpload("b", "mp", "text/plain", Map.of());
        PartUploadInfo p1 = store.uploadPart("b", "mp", uploadId, 1, new byte[] {1, 2, 3});
        PartUploadInfo p2 = store.uploadPart("b", "mp", uploadId, 2, new byte[] {4, 5});
        store.completeMultipartUpload("b", "mp", uploadId, List.of(p1, p2));
        Response mpHead = exchange(HttpMethod.HEAD, "/b/mp", null);
        String mpEtag = mpHead.etag();
        assertThat(mpEtag).endsWith("-2\"");

        assertThat(exchange(HttpMethod.GET, "/b/mp", h -> h.set("If-Match", mpEtag)).status)
                .isEqualTo(200);
        assertNotModified(exchange(HttpMethod.HEAD, "/b/mp", h -> h.set("If-None-Match", mpEtag)),
                mpEtag, mpHead.header(HttpHeaderNames.LAST_MODIFIED));
        String withoutCount = mpEtag.substring(0, mpEtag.length() - 3) + "\"";
        assertThat(exchange(HttpMethod.GET, "/b/mp", h -> h.set("If-Match", withoutCount)).status)
                .isEqualTo(412);
    }

    private void assertNotModified(Response r) {
        assertNotModified(r, etag, lastModified);
    }

    private static void assertNotModified(Response r, String expectedEtag, String expectedLastModified) {
        assertThat(r.status).isEqualTo(304);
        assertThat(r.body).isEmpty();
        assertThat(r.etag()).isEqualTo(expectedEtag);
        assertThat(r.header(HttpHeaderNames.LAST_MODIFIED)).isEqualTo(expectedLastModified);
        assertThat(r.header(HttpHeaderNames.CONTENT_LENGTH)).isNull();
        assertThat(r.header(HttpHeaderNames.CONTENT_RANGE)).isNull();
        assertThat(r.header("x-amz-meta-owner")).isNull();
    }

    private static String date(Instant instant) {
        return DateTimeFormatter.RFC_1123_DATE_TIME.format(instant.atZone(ZoneOffset.UTC));
    }

    private Response exchange(HttpMethod method, String uri, Consumer<HttpHeaders> headers) {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store,
                S3GatewayConfig.fromProperties(p, Map.of())));
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri,
                Unpooled.EMPTY_BUFFER);
        if (headers != null) {
            headers.accept(request.headers());
        }
        channel.writeInbound(request);
        FullHttpResponse response = channel.readOutbound();
        Response captured = new Response(response.status().code(),
                response.content().toString(StandardCharsets.UTF_8), response.headers().copy());
        response.release();
        channel.finishAndReleaseAll();
        return captured;
    }

    private record Response(int status, String body, HttpHeaders headers) {
        String header(CharSequence name) {
            return headers.get(name);
        }

        String etag() {
            return headers.get(HttpHeaderNames.ETAG);
        }
    }
}
