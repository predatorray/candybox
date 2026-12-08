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
import java.util.Properties;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** S3 object tagging through the gateway (#250), against the in-memory store. */
class S3ObjectTaggingTest {

    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void bucket() {
        exchange(HttpMethod.PUT, "/photos", new byte[0], null);
    }

    private static String tagging(String... keyValues) {
        StringBuilder xml = new StringBuilder("<Tagging><TagSet>");
        for (int i = 0; i < keyValues.length; i += 2) {
            xml.append("<Tag><Key>").append(keyValues[i]).append("</Key><Value>")
                    .append(keyValues[i + 1]).append("</Value></Tag>");
        }
        return xml.append("</TagSet></Tagging>").toString();
    }

    private Response putObject(String key, String body, Consumer<HttpHeaders> headers) {
        return exchange(HttpMethod.PUT, "/photos/" + key, body.getBytes(StandardCharsets.UTF_8),
                headers);
    }

    private Response putTagging(String key, String xml) {
        return exchange(HttpMethod.PUT, "/photos/" + key + "?tagging",
                xml.getBytes(StandardCharsets.UTF_8), null);
    }

    private Response getTagging(String key) {
        return exchange(HttpMethod.GET, "/photos/" + key + "?tagging", null, null);
    }

    @Test
    void putGetAndDeleteObjectTaggingWithoutTouchingTheObject() {
        putObject("cat.txt", "meow", null);
        Response before = exchange(HttpMethod.HEAD, "/photos/cat.txt", null, null);
        assertThat(before.header(S3Tagging.COUNT_HEADER)).isNull();
        assertThat(getTagging("cat.txt").body).contains("<TagSet></TagSet>");

        Response put = putTagging("cat.txt", tagging("1", "one", "0", "zero"));
        assertThat(put.status).as(put.body).isEqualTo(200);
        Response got = getTagging("cat.txt");
        assertThat(got.status).isEqualTo(200);
        // Sorted by key, like RGW.
        assertThat(got.body).contains("<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                + "<TagSet><Tag><Key>0</Key><Value>zero</Value></Tag>"
                + "<Tag><Key>1</Key><Value>one</Value></Tag></TagSet></Tagging>");
        Response head = exchange(HttpMethod.HEAD, "/photos/cat.txt", null, null);
        assertThat(head.header(S3Tagging.COUNT_HEADER)).isEqualTo("2");
        assertThat(exchange(HttpMethod.GET, "/photos/cat.txt", null, null)
                .header(S3Tagging.COUNT_HEADER)).isEqualTo("2");
        assertThat(head.header("ETag")).isEqualTo(before.header("ETag"));

        // A second PUT replaces the whole set.
        putTagging("cat.txt", tagging("key3", "val3"));
        assertThat(getTagging("cat.txt").body).contains("<Key>key3</Key>").doesNotContain("<Key>0</Key>");

        Response deleted = exchange(HttpMethod.DELETE, "/photos/cat.txt?tagging", null, null);
        assertThat(deleted.status).isEqualTo(204);
        assertThat(getTagging("cat.txt").body).doesNotContain("<Tag>");
        assertThat(exchange(HttpMethod.GET, "/photos/cat.txt", null, null).body).isEqualTo("meow");
    }

    @Test
    void taggingAMissingObjectIsNoSuchKey() {
        assertThat(getTagging("nope").status).isEqualTo(404);
        assertThat(putTagging("nope", tagging("a", "b")).body).contains("NoSuchKey");
        assertThat(exchange(HttpMethod.DELETE, "/photos/nope?tagging", null, null).status)
                .isEqualTo(404);
    }

    @Test
    void putObjectStoresTheTaggingHeaderAndAnOverwriteDropsIt() {
        Response put = putObject("tagged", "AAAA", h -> h.set("x-amz-tagging", "foo=bar&bar"));
        assertThat(put.status).as(put.body).isEqualTo(200);
        // "bar" without '=' is an empty value; the response is sorted by key.
        assertThat(getTagging("tagged").body).contains("<Tag><Key>bar</Key><Value></Value></Tag>"
                + "<Tag><Key>foo</Key><Value>bar</Value></Tag>");
        putObject("encoded", "x", h -> h.set("x-amz-tagging", "a%20b=c%26d&e=f%3Dg"));
        assertThat(getTagging("encoded").body).contains("<Key>a b</Key><Value>c&amp;d</Value>")
                .contains("<Key>e</Key><Value>f=g</Value>");

        putObject("tagged", "BBBB", null);
        assertThat(getTagging("tagged").body).doesNotContain("<Tag>");
    }

    @ParameterizedTest
    @ValueSource(strings = {"a=1&a=2", "=empty-key", "k1&k2&k3&k4&k5&k6&k7&k8&k9&k10&k11"})
    void invalidTaggingHeadersAreRejectedBeforeAnyWrite(String header) {
        Response r = putObject("bad", "x", h -> h.set("x-amz-tagging", header));
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>InvalidTag</Code>");
        assertThat(exchange(HttpMethod.HEAD, "/photos/bad", null, null).status).isEqualTo(404);
    }

    @Test
    void tagLimitsMatchS3() {
        putObject("lim", "x", null);
        String[] ten = new String[20];
        for (int i = 0; i < 10; i++) {
            ten[2 * i] = "k" + i;
            ten[2 * i + 1] = "v" + i;
        }
        assertThat(putTagging("lim", tagging(ten)).status).isEqualTo(200);
        String[] eleven = java.util.Arrays.copyOf(ten, 22);
        eleven[20] = "k10";
        eleven[21] = "v10";
        Response tooMany = putTagging("lim", tagging(eleven));
        assertThat(tooMany.status).isEqualTo(400);
        assertThat(tooMany.body).contains("<Code>InvalidTag</Code>");

        assertThat(putTagging("lim", tagging("k".repeat(128), "v".repeat(256))).status)
                .isEqualTo(200);
        assertThat(putTagging("lim", tagging("k".repeat(129), "v")).body).contains("InvalidTag");
        assertThat(putTagging("lim", tagging("k", "v".repeat(257))).body).contains("InvalidTag");
        assertThat(putTagging("lim", tagging("dup", "1", "dup", "2")).body).contains("InvalidTag");
        // The rejected requests changed nothing.
        assertThat(getTagging("lim").body).contains("<Key>" + "k".repeat(128) + "</Key>");

        assertThat(putTagging("lim", "<Tagging><TagSet><Tag><Value>v</Value></Tag></TagSet>"
                + "</Tagging>").body).contains("MalformedXML");
        assertThat(putTagging("lim", "not xml").body).contains("MalformedXML");
        assertThat(putTagging("lim", "<Other/>").body).contains("MalformedXML");
    }

    @Test
    void multipartUploadAppliesTheTaggingHeaderAtCompletion() {
        Response create = exchange(HttpMethod.POST, "/photos/mp.bin?uploads", new byte[0],
                h -> h.set("x-amz-tagging", "Hello=World&foo=bar"));
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        String etag = exchange(HttpMethod.PUT, "/photos/mp.bin?partNumber=1&uploadId=" + uploadId,
                "data".getBytes(StandardCharsets.UTF_8), null).header("ETag");
        Response complete = exchange(HttpMethod.POST, "/photos/mp.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + etag
                        + "</ETag></Part></CompleteMultipartUpload>")
                        .getBytes(StandardCharsets.UTF_8), null);
        assertThat(complete.status).as(complete.body).isEqualTo(200);
        assertThat(getTagging("mp.bin").body).contains("<Tag><Key>Hello</Key><Value>World</Value>"
                + "</Tag><Tag><Key>foo</Key><Value>bar</Value></Tag>");
    }

    @Test
    void copyKeepsTheSourceTagsUnlessTheTaggingDirectiveReplacesThem() {
        putObject("src", "meow", h -> h.set("x-amz-tagging", "a=1"));
        // COPY (the default) keeps the source's tags, even with a metadata REPLACE; the request's
        // x-amz-tagging is ignored.
        exchange(HttpMethod.PUT, "/photos/copy1", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-tagging", "ignored=yes");
        });
        assertThat(getTagging("copy1").body).contains("<Key>a</Key>").doesNotContain("ignored");
        exchange(HttpMethod.PUT, "/photos/copy2", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-metadata-directive", "REPLACE");
            h.set("x-amz-meta-x", "y");
        });
        assertThat(getTagging("copy2").body).contains("<Key>a</Key>");

        // REPLACE takes the request's tags (none clears them), independent of the metadata.
        Response replaced = exchange(HttpMethod.PUT, "/photos/copy3", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-tagging-directive", "REPLACE");
            h.set("x-amz-tagging", "b=2");
        });
        assertThat(replaced.status).as(replaced.body).isEqualTo(200);
        assertThat(getTagging("copy3").body).contains("<Key>b</Key>").doesNotContain("<Key>a</Key>");
        exchange(HttpMethod.PUT, "/photos/copy4", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-tagging-directive", "REPLACE");
        });
        assertThat(getTagging("copy4").body).doesNotContain("<Tag>");
        assertThat(getTagging("src").body).contains("<Key>a</Key>");

        Response bad = exchange(HttpMethod.PUT, "/photos/copy5", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-tagging-directive", "MERGE");
        });
        assertThat(bad.status).isEqualTo(400);
        assertThat(bad.body).contains("InvalidArgument");
        // Replacing only the tags does not make a self-copy legal (as on AWS).
        Response self = exchange(HttpMethod.PUT, "/photos/src", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src");
            h.set("x-amz-tagging-directive", "REPLACE");
            h.set("x-amz-tagging", "b=2");
        });
        assertThat(self.body).contains("InvalidRequest");
    }

    @Test
    void bucketTaggingStaysUnsupported() {
        assertThat(exchange(HttpMethod.GET, "/photos?tagging", null, null).status).isEqualTo(501);
        assertThat(exchange(HttpMethod.PUT, "/photos?tagging",
                tagging("a", "b").getBytes(StandardCharsets.UTF_8), null).status).isEqualTo(501);
    }

    // ---- plumbing -------------------------------------------------------------------------------

    private static S3GatewayConfig config() {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        return S3GatewayConfig.fromProperties(p, java.util.Map.of());
    }

    private Response exchange(HttpMethod method, String uri, byte[] body,
                              Consumer<HttpHeaders> headers) {
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store, config()));
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri,
                body == null ? Unpooled.EMPTY_BUFFER : Unpooled.wrappedBuffer(body));
        if (headers != null) {
            headers.accept(request.headers());
        }
        channel.writeInbound(request);
        FullHttpResponse response = channel.readOutbound();
        String content = response.content().toString(StandardCharsets.UTF_8);
        Response captured = new Response(response.status().code(), content,
                response.headers().copy());
        response.release();
        channel.finishAndReleaseAll();
        return captured;
    }

    private static String between(String s, String start, String end) {
        int a = s.indexOf(start) + start.length();
        return s.substring(a, s.indexOf(end, a));
    }

    private record Response(int status, String body, HttpHeaders headers) {
        String header(String name) {
            return headers.get(name);
        }
    }
}
