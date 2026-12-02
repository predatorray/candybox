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
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.common.checksum.Crc32c;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * S3 conditional writes (issue #242): one test per row of the issue's table. The gateway only
 * translates headers; {@link FakeCandyStore} evaluates them the way the partition owner does.
 */
class S3ConditionalWriteTest {

    private static final String PRECONDITION_MESSAGE =
            "At least one of the pre-conditions you specified did not hold";

    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void setUp() {
        store.createBox("b");
    }

    private record Response(int status, String body, String etag) {
        void assertPreconditionFailed() {
            assertThat(status).isEqualTo(412);
            assertThat(body).contains("<Code>PreconditionFailed</Code>")
                    .contains(PRECONDITION_MESSAGE);
        }
    }

    private Response send(HttpMethod method, String uri, Map<String, String> headers, String body) {
        Properties properties = new Properties();
        properties.setProperty("zookeeper.connect", "unused:2181");
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store,
                S3GatewayConfig.fromProperties(properties, Map.of())));
        try {
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri,
                    Unpooled.copiedBuffer(body == null ? "" : body, StandardCharsets.UTF_8));
            headers.forEach((k, v) -> request.headers().set(k, v));
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            try {
                return new Response(response.status().code(),
                        response.content().toString(StandardCharsets.UTF_8),
                        response.headers().get("ETag"));
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private Response put(String key, String value, Map<String, String> headers) {
        return send(HttpMethod.PUT, "/b/" + key, headers, value);
    }

    private String etag(String key) {
        return Etag.of(store.headCandy("b", key));
    }

    private String content(String key) {
        return new String(store.getCandy("b", key), StandardCharsets.UTF_8);
    }

    private static Map<String, String> headers(String... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    @Test
    void theMd5EtagAPutReturnsWorksInIfMatchAndIfNoneMatch() {
        Response v1 = put("k", "v1", Map.of());
        assertThat(v1.etag()).isEqualTo(Etag.ofBody("v1".getBytes(StandardCharsets.UTF_8)));
        put("k", "v2", headers("If-None-Match", v1.etag())).assertPreconditionFailed();
        Response v2 = put("k", "v2", headers("If-Match", v1.etag()));
        assertThat(v2.status()).isEqualTo(200);
        put("k", "v3", headers("If-Match", v1.etag())).assertPreconditionFailed(); // stale
        // The same digest as a multipart ETag ("-1") is a different entity.
        put("k", "v3", headers("If-Match", v2.etag().replace("\"", "") + "-1"))
                .assertPreconditionFailed();
        assertThat(put("k", "v3", headers("If-None-Match", v1.etag())).status()).isEqualTo(200);
        assertThat(content("k")).isEqualTo("v3");
    }

    @Test
    void multipartEtagsIncludingMinusOneWorkInIfMatch() {
        for (int parts : new int[] {1, 2}) {
            String key = "mp" + parts;
            String uploadId = store.createMultipartUpload("b", key, null, Map.of());
            StringBuilder body = new StringBuilder("<CompleteMultipartUpload>");
            for (int n = 1; n <= parts; n++) {
                PartUploadInfo part = store.uploadPart("b", key, uploadId, n,
                        ("part" + n).getBytes(StandardCharsets.UTF_8));
                body.append("<Part><PartNumber>").append(n).append("</PartNumber><ETag>")
                        .append(Etag.unquoted(part)).append("</ETag></Part>");
            }
            body.append("</CompleteMultipartUpload>");
            Response done = send(HttpMethod.POST, "/b/" + key + "?uploadId=" + uploadId, Map.of(),
                    body.toString());
            assertThat(done.status()).isEqualTo(200);
            String etag = etag(key);
            assertThat(etag).endsWith("-" + parts + "\"");
            put(key, "x", headers("If-Match", etag.substring(0, etag.lastIndexOf('-')) + "\""))
                    .assertPreconditionFailed(); // without "-N"
            put(key, "x", headers("If-None-Match", etag)).assertPreconditionFailed();
            assertThat(put(key, "x", headers("If-Match", etag)).status()).isEqualTo(200);
        }
    }

    @Test
    void aLegacyObjectMatchesItsCrcFormEtagOnly() {
        store.legacyEtags = true; // written before ETags were stored
        put("old", "v1", Map.of());
        store.legacyEtags = false;
        String crcForm = etag("old");
        assertThat(crcForm).isEqualTo(Etag.of(Crc32c.of("v1".getBytes(StandardCharsets.UTF_8))));
        put("old", "v2", headers("If-Match", Etag.ofBody("v1".getBytes(StandardCharsets.UTF_8))))
                .assertPreconditionFailed(); // its MD5 was never stored
        put("old", "v2", headers("If-None-Match", crcForm)).assertPreconditionFailed();
        assertThat(put("old", "v2", headers("If-Match", crcForm)).status()).isEqualTo(200);
        // The rewrite stored an MD5 ETag, so the CRC form no longer names it.
        put("old", "v3", headers("If-Match", crcForm)).assertPreconditionFailed();
    }

    @Test
    void putIfNoneMatchStarCreatesOnlyOnce() {
        assertThat(put("k", "v1", headers("If-None-Match", "*")).status()).isEqualTo(200);
        put("k", "v2", headers("If-None-Match", "*")).assertPreconditionFailed();
        assertThat(content("k")).isEqualTo("v1");
    }

    @Test
    void putIfMatchIsACompareAndSwap() {
        put("k", "v1", Map.of());
        String v1 = etag("k");
        Response swapped = put("k", "v2", headers("If-Match", v1));
        assertThat(swapped.status()).isEqualTo(200);
        assertThat(swapped.etag()).isEqualTo(etag("k"));

        put("k", "v3", headers("If-Match", v1)).assertPreconditionFailed(); // stale
        put("k", "v3", headers("If-Match", "\"different-etag\"")).assertPreconditionFailed();
        put("k", "v3", headers("If-Match", "W/" + etag("k"))).assertPreconditionFailed(); // weak
        assertThat(content("k")).isEqualTo("v2");

        assertThat(put("k", "v3", headers("If-Match", "\"x\", " + etag("k"))).status())
                .isEqualTo(200); // any tag of a list may match
        assertThat(content("k")).isEqualTo("v3");
    }

    @Test
    void ifMatchStarRequiresAnExistingObject() {
        assertThat(put("k", "v1", headers("If-Match", "*")).status()).isEqualTo(404);
        put("k", "v1", Map.of());
        assertThat(put("k", "v2", headers("If-Match", "*")).status()).isEqualTo(200);
        // If-None-Match with a tag (not only *) is honored: it fails only on a match.
        put("k", "v3", headers("If-None-Match", etag("k"))).assertPreconditionFailed();
        // If-None-Match uses weak comparison (RFC 9110), so W/ on the current tag still matches.
        put("k", "v3", headers("If-None-Match", "W/" + etag("k"))).assertPreconditionFailed();
        assertThat(put("k", "v3", headers("If-None-Match", "\"badetag\"")).status()).isEqualTo(200);
    }

    @Test
    void putIfMatchOnAMissingKeyIsNoSuchKey() {
        Response response = put("missing", "v", headers("If-Match", Etag.of(Crc32c.of(new byte[0]))));
        assertThat(response.status()).isEqualTo(404);
        assertThat(response.body()).contains("<Code>NoSuchKey</Code>");
        assertThat(store.listCandies("b", null, null, null, 10).entries()).isEmpty();
    }

    @Test
    void completeMultipartUploadHonorsBothHeaders() {
        put("k", "existing", Map.of());
        String uploadId = store.createMultipartUpload("b", "k", null, Map.of());
        PartUploadInfo part = store.uploadPart("b", "k", uploadId, 1,
                "part".getBytes(StandardCharsets.UTF_8));
        String body = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
                + Etag.of(part.crc32c()) + "</ETag></Part></CompleteMultipartUpload>";
        String uri = "/b/k?uploadId=" + uploadId;

        send(HttpMethod.POST, uri, headers("If-None-Match", "*"), body).assertPreconditionFailed();
        send(HttpMethod.POST, uri, headers("If-Match", "\"00000000000000000000000000000000\""), body)
                .assertPreconditionFailed();
        assertThat(content("k")).isEqualTo("existing"); // and the upload is still open:
        assertThat(send(HttpMethod.POST, uri, headers("If-Match", etag("k")), body).status())
                .isEqualTo(200);
        assertThat(content("k")).isEqualTo("part");
    }

    @Test
    void copyObjectDestinationPreconditions() {
        put("src", "source", Map.of());
        put("dst", "target", Map.of());
        Map<String, String> copy = headers("x-amz-copy-source", "/b/src");

        Map<String, String> createOnly = new LinkedHashMap<>(copy);
        createOnly.put("If-None-Match", "*");
        send(HttpMethod.PUT, "/b/dst", createOnly, null).assertPreconditionFailed();

        Map<String, String> stale = new LinkedHashMap<>(copy);
        stale.put("If-Match", "\"00000000000000000000000000000000\"");
        send(HttpMethod.PUT, "/b/dst", stale, null).assertPreconditionFailed();
        send(HttpMethod.PUT, "/b/missing", stale, null).assertPreconditionFailed();
        assertThat(content("dst")).isEqualTo("target");

        Map<String, String> current = new LinkedHashMap<>(copy);
        current.put("If-Match", etag("dst"));
        assertThat(send(HttpMethod.PUT, "/b/dst", current, null).status()).isEqualTo(200);
        assertThat(content("dst")).isEqualTo("source");
        assertThat(send(HttpMethod.PUT, "/b/fresh", createOnly, null).status()).isEqualTo(200);
    }

    @Test
    void copyObjectSourcePreconditions() {
        put("src", "source", Map.of());
        long modified = 1_700_000_000_000L;
        store.setCreated("b", "src", modified);
        DateTimeFormatter http = DateTimeFormatter.RFC_1123_DATE_TIME;
        String before = http.format(ZonedDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(modified - 60_000), ZoneOffset.UTC));
        String after = http.format(ZonedDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(modified + 60_000), ZoneOffset.UTC));

        for (String[] failing : List.of(
                new String[]{"x-amz-copy-source-if-match", "\"00000000000000000000000000000000\""},
                new String[]{"x-amz-copy-source-if-none-match", etag("src")},
                new String[]{"x-amz-copy-source-if-modified-since", after},
                new String[]{"x-amz-copy-source-if-unmodified-since", before})) {
            send(HttpMethod.PUT, "/b/dst", headers("x-amz-copy-source", "/b/src",
                    failing[0], failing[1]), null).assertPreconditionFailed();
        }
        assertThat(store.listCandies("b", "dst", null, null, 10).entries()).isEmpty();

        // S3's combination rules: a true if-match overrides a false if-unmodified-since.
        assertThat(send(HttpMethod.PUT, "/b/dst", headers("x-amz-copy-source", "/b/src",
                "x-amz-copy-source-if-match", etag("src"),
                "x-amz-copy-source-if-unmodified-since", before,
                "x-amz-copy-source-if-modified-since", before), null).status()).isEqualTo(200);
        assertThat(content("dst")).isEqualTo("source");
    }

    @Test
    void uploadPartCopySourcePrecondition() {
        put("src", "source", Map.of());
        String uploadId = store.createMultipartUpload("b", "dst", null, Map.of());
        String uri = "/b/dst?partNumber=1&uploadId=" + uploadId;
        send(HttpMethod.PUT, uri, headers("x-amz-copy-source", "/b/src",
                "x-amz-copy-source-if-match", "\"00000000000000000000000000000000\""), null)
                .assertPreconditionFailed();
        assertThat(store.listParts("b", "dst", uploadId, 0, 10).parts()).isEmpty();
        assertThat(send(HttpMethod.PUT, uri, headers("x-amz-copy-source", "/b/src",
                "x-amz-copy-source-if-match", etag("src")), null).status()).isEqualTo(200);
    }

    @Test
    void deleteObjectIfMatch() {
        put("k", "v1", Map.of());
        String v1 = etag("k");
        put("k", "v2", Map.of());
        send(HttpMethod.DELETE, "/b/k", headers("If-Match", v1), null).assertPreconditionFailed();
        assertThat(content("k")).isEqualTo("v2");
        assertThat(send(HttpMethod.DELETE, "/b/k", headers("If-Match", etag("k")), null).status())
                .isEqualTo(204);
        // If-Match (including *) against a missing key fails: AWS documents 412 for general
        // purpose buckets, and OpenDAL test_delete_with_if_match_missing expects it. (Ceph RGW
        // answers 204; its test_delete_object_if_match is marked fails_on_aws.)
        send(HttpMethod.DELETE, "/b/k", headers("If-Match", v1), null).assertPreconditionFailed();
        send(HttpMethod.DELETE, "/b/k", headers("If-Match", "*"), null).assertPreconditionFailed();
        // An unconditional delete of a missing key stays idempotent.
        assertThat(send(HttpMethod.DELETE, "/b/k", Map.of(), null).status()).isEqualTo(204);
    }

    @Test
    void deleteObjectsAppliesEachEtagIndependently() {
        put("match", "m", Map.of());
        put("stale", "s1", Map.of());
        String staleTag = etag("stale");
        put("stale", "s2", Map.of());
        String body = "<Delete>"
                + "<Object><Key>match</Key><ETag>" + etag("match") + "</ETag></Object>"
                + "<Object><Key>stale</Key><ETag>" + staleTag + "</ETag></Object>"
                + "<Object><Key>plain</Key></Object>"
                + "</Delete>";
        Response response = send(HttpMethod.POST, "/b?delete", Map.of(), body);
        assertThat(response.status()).isEqualTo(200);
        assertThat(response.body()).contains("<Deleted><Key>match</Key></Deleted>")
                .contains("<Deleted><Key>plain</Key></Deleted>")
                .contains("<Key>stale</Key><Code>PreconditionFailed</Code>");
        assertThat(content("stale")).isEqualTo("s2");
        assertThat(store.listCandies("b", "match", null, null, 10).entries()).isEmpty();

        // A per-object ETag against a key that no longer exists is a per-key error.
        Response again = send(HttpMethod.POST, "/b?delete", Map.of(),
                "<Delete><Object><Key>match</Key><ETag>\"badetag\"</ETag></Object></Delete>");
        assertThat(again.status()).isEqualTo(200);
        assertThat(again.body()).contains("<Key>match</Key><Code>PreconditionFailed</Code>")
                .doesNotContain("<Deleted>");
    }
}
