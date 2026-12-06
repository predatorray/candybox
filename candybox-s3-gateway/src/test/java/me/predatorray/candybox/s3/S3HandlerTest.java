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
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.checksum.Crc32c;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class S3HandlerTest {

    private final FakeCandyStore store = new FakeCandyStore();

    // ---- buckets ---------------------------------------------------------------------------

    @Test
    void createHeadAndListBuckets() {
        assertThat(put("/photos").status).isEqualTo(200);
        assertThat(head("/photos").status).isEqualTo(200);
        assertThat(head("/missing").status).isEqualTo(404);

        Response list = get("/");
        assertThat(list.status).isEqualTo(200);
        assertThat(list.body).contains("<Name>photos</Name>");
    }

    @Test
    void createDuplicateBucketReturns409() {
        put("/photos");
        assertThat(put("/photos").status).isEqualTo(409);
    }

    @Test
    void deleteNonEmptyBucketReturns409() {
        put("/photos");
        put("/photos/cat.txt", "hi".getBytes(StandardCharsets.UTF_8), null);
        Response r = delete("/photos");
        assertThat(r.status).isEqualTo(409);
        assertThat(r.body).contains("<Code>BucketNotEmpty</Code>");
    }

    // ---- objects ---------------------------------------------------------------------------

    @Test
    void putGetRoundTripWithDeterministicEtag() {
        put("/photos");
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8);
        Response p = put("/photos/hello.txt", data, h -> h.set(HttpHeaderNames.CONTENT_TYPE, "text/plain"));
        assertThat(p.status).isEqualTo(200);
        String expectedEtag = Etag.ofBody(data);
        assertThat(p.etag()).isEqualTo(expectedEtag);

        Response g = get("/photos/hello.txt");
        assertThat(g.status).isEqualTo(200);
        assertThat(g.body).isEqualTo("hello candybox");
        assertThat(g.header(HttpHeaderNames.CONTENT_TYPE)).isEqualTo("text/plain");
        assertThat(g.etag()).isEqualTo(expectedEtag);
    }

    @Test
    void userMetadataRoundTrips() {
        put("/photos");
        put("/photos/cat.txt", "x".getBytes(StandardCharsets.UTF_8),
                h -> h.set("x-amz-meta-Owner", "alice"));
        Response h = head("/photos/cat.txt");
        assertThat(h.status).isEqualTo(200);
        assertThat(h.header("x-amz-meta-owner")).isEqualTo("alice");
        assertThat(h.header(HttpHeaderNames.CONTENT_LENGTH)).isEqualTo("1");
    }

    @Test
    void getMissingKeyReturns404NoSuchKey() {
        put("/photos");
        Response r = get("/photos/nope.txt");
        assertThat(r.status).isEqualTo(404);
        assertThat(r.body).contains("<Code>NoSuchKey</Code>");
    }

    @Test
    void deleteIsIdempotent() {
        put("/photos");
        assertThat(delete("/photos/never.txt").status).isEqualTo(204);
    }

    @Test
    void copyObjectSameBucket() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), null);
        Response c = put("/photos/copy.txt", new byte[0],
                h -> h.set("x-amz-copy-source", "/photos/cat.txt"));
        assertThat(c.status).isEqualTo(200);
        assertThat(c.body).contains("<CopyObjectResult>");
        assertThat(get("/photos/copy.txt").body).isEqualTo("meow");
    }

    @Test
    void copyObjectDefaultDirectiveKeepsSourceMetadata() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), h -> {
            h.set("Content-Type", "text/plain");
            h.set("x-amz-meta-color", "grey");
        });
        Response c = put("/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/cat.txt");
            h.set("Content-Type", "image/png");
            h.set("x-amz-meta-color", "black");
        });
        assertThat(c.status).as(c.body).isEqualTo(200);
        Response h = head("/photos/copy.txt");
        assertThat(h.header("Content-Type")).isEqualTo("text/plain");
        assertThat(h.header("x-amz-meta-color")).isEqualTo("grey");
    }

    @Test
    void copyObjectReplaceDirectiveAppliesRequestMetadata() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), h -> {
            h.set("Content-Type", "text/plain");
            h.set("x-amz-meta-color", "grey");
        });
        Response c = put("/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/cat.txt");
            h.set("x-amz-metadata-directive", "REPLACE");
            h.set("Content-Type", "image/png");
            h.set("x-amz-meta-size", "small");
        });
        assertThat(c.status).as(c.body).isEqualTo(200);
        Response h = head("/photos/copy.txt");
        assertThat(h.header("Content-Type")).isEqualTo("image/png");
        assertThat(h.header("x-amz-meta-size")).isEqualTo("small");
        assertThat(h.header("x-amz-meta-color")).isNull();
        assertThat(get("/photos/copy.txt").body).isEqualTo("meow");
        // The source is untouched.
        assertThat(head("/photos/cat.txt").header("x-amz-meta-color")).isEqualTo("grey");
    }

    @Test
    void copyObjectOntoItselfWithReplaceUpdatesMetadataInPlace() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), h -> {
            h.set("Content-Type", "text/plain");
            h.set("x-amz-meta-color", "grey");
        });
        String etagBefore = head("/photos/cat.txt").header("ETag");
        Response c = put("/photos/cat.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/cat.txt");
            h.set("x-amz-metadata-directive", "REPLACE");
            h.set("x-amz-meta-color", "orange");
        });
        assertThat(c.status).as(c.body).isEqualTo(200);
        assertThat(c.body).contains("<CopyObjectResult>");
        Response h = head("/photos/cat.txt");
        // Same bytes, so the stored ETag (the MD5 of "meow") is kept.
        assertThat(h.header("ETag")).isEqualTo(etagBefore);
        assertThat(c.body).contains(etagBefore.replace("\"", ""));
        // REPLACE without a Content-Type falls back to the default, as a PUT would.
        assertThat(h.header("Content-Type")).isEqualTo("application/octet-stream");
        assertThat(h.header("x-amz-meta-color")).isEqualTo("orange");
        assertThat(get("/photos/cat.txt").body).isEqualTo("meow");
    }

    @Test
    void copyObjectOntoItselfWithoutChangesIsInvalidRequest() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8),
                h -> h.set("x-amz-meta-color", "grey"));
        for (String directive : new String[] {null, "COPY"}) {
            Response c = put("/photos/cat.txt", new byte[0], h -> {
                h.set("x-amz-copy-source", "/photos/cat.txt");
                if (directive != null) {
                    h.set("x-amz-metadata-directive", directive);
                }
            });
            assertThat(c.status).isEqualTo(400);
            assertThat(c.body).contains("<Code>InvalidRequest</Code>")
                    .contains("trying to copy an object to itself without changing");
        }
        assertThat(head("/photos/cat.txt").header("x-amz-meta-color")).isEqualTo("grey");
    }

    @Test
    void copyObjectWithUnknownMetadataDirectiveIsInvalidArgument() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), null);
        Response c = put("/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/cat.txt");
            h.set("x-amz-metadata-directive", "MERGE");
        });
        assertThat(c.status).isEqualTo(400);
        assertThat(c.body).contains("<Code>InvalidArgument</Code>");
        assertThat(get("/photos/copy.txt").status).isEqualTo(404);
    }

    /** Keys stored as given; the copy source carries each URL-encoded once, as SDKs send it. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
        "pct%41key|/photos/pct%2541key",
        "a+b|photos/a%2Bb",
        "a+b|/photos/a+b",
        "a b|/photos/a%20b",
        "\uD83D\uDE40/\uD83D\uDE00.parquet|/photos/%F0%9F%99%80/%F0%9F%98%80.parquet",
        "%F0%9F%99%80/%F0%9F%98%80.parquet|photos/%25F0%259F%2599%2580/%25F0%259F%2598%2580.parquet",
    })
    void copyObjectDecodesCopySourceExactlyOnce(String key, String copySource) {
        put("/photos");
        store.putCandy("photos", key, "meow".getBytes(StandardCharsets.UTF_8),
                "text/plain", java.util.Map.of());
        Response c = put("/photos/copy.txt", new byte[0], h -> h.set("x-amz-copy-source", copySource));
        assertThat(c.status).as(c.body).isEqualTo(200);
        assertThat(get("/photos/copy.txt").body).isEqualTo("meow");
    }

    @Test
    void copyObjectWithSourceVersionIdNotImplemented() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), null);
        Response c = put("/photos/copy.txt", new byte[0],
                h -> h.set("x-amz-copy-source", "/photos/cat.txt?versionId=1"));
        assertThat(c.status).isEqualTo(501);
        assertThat(c.body).contains("<Code>NotImplemented</Code>");
    }

    @Test
    void crossBucketCopyNotImplemented() {
        put("/photos");
        put("/other");
        Response c = put("/photos/copy.txt", new byte[0],
                h -> h.set("x-amz-copy-source", "/other/cat.txt"));
        assertThat(c.status).isEqualTo(501);
    }

    // ---- listing ---------------------------------------------------------------------------

    @Test
    void listObjectsWithDelimiterRollsUpCommonPrefixes() {
        put("/photos");
        put("/photos/a/x.txt", "1".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/a/sub/y.txt", "2".getBytes(StandardCharsets.UTF_8), null);
        Response r = get("/photos?prefix=a/&delimiter=/");
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).contains("<Key>a/x.txt</Key>")
                .contains("<Prefix>a/sub/</Prefix>")
                .doesNotContain("<Key>a/sub/y.txt</Key>");
    }

    @Test
    void delimiterPagesEmitEachCommonPrefixOnceAndCountItTowardMaxKeys() {
        put("/photos");
        for (int i = 0; i < 50; i++) {
            put("/photos/a/" + i, "v".getBytes(StandardCharsets.UTF_8), null);
        }
        put("/photos/b/1", "v".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/c", "v".getBytes(StandardCharsets.UTF_8), null);

        Response v2 = get("/photos?list-type=2&delimiter=/&max-keys=2");
        assertThat(v2.body).contains("<Prefix>a/</Prefix>").contains("<Prefix>b/</Prefix>")
                .doesNotContain("<Key>").contains("<KeyCount>2</KeyCount>")
                .contains("<IsTruncated>true</IsTruncated>");
        String token = between(v2.body, "<NextContinuationToken>", "</NextContinuationToken>");
        Response v2Next = get("/photos?list-type=2&delimiter=/&max-keys=2&continuation-token=" + token);
        assertThat(v2Next.body).contains("<Key>c</Key>").doesNotContain("<CommonPrefixes>")
                .contains("<KeyCount>1</KeyCount>").contains("<IsTruncated>false</IsTruncated>");

        Response v1 = get("/photos?delimiter=/&max-keys=1");
        assertThat(v1.body).contains("<Prefix>a/</Prefix>").contains("<NextMarker>a/</NextMarker>");
        Response v1Next = get("/photos?delimiter=/&max-keys=1&marker=a/");
        assertThat(v1Next.body).contains("<Prefix>b/</Prefix>").doesNotContain("<Prefix>a/</Prefix>");

        Response versions = get("/photos?versions&delimiter=/&max-keys=1&key-marker=a/");
        assertThat(versions.body).contains("<Prefix>b/</Prefix>").doesNotContain("<Prefix>a/</Prefix>")
                .contains("<NextKeyMarker>b/</NextKeyMarker>");
    }

    @Test
    void delimiterListingAgainstNodesThatIgnoreTheDelimiterIsRolledUpByTheGateway() {
        put("/photos");
        put("/photos/a/sub/1", "v".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/a/x", "v".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/b/1", "v".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/c", "v".getBytes(StandardCharsets.UTF_8), null);
        store.ignoreDelimiter = true;

        Response r = get("/photos?list-type=2&delimiter=/");
        assertThat(r.body).contains("<CommonPrefixes><Prefix>a/</Prefix></CommonPrefixes>"
                        + "<CommonPrefixes><Prefix>b/</Prefix></CommonPrefixes>")
                .contains("<Key>c</Key>").doesNotContain("<Key>a/").doesNotContain("<Key>b/");
    }

    @Test
    void listObjectsPaginatesWithContinuationToken() {
        put("/photos");
        for (String k : new String[]{"k1", "k2", "k3"}) {
            put("/photos/" + k, "v".getBytes(StandardCharsets.UTF_8), null);
        }
        Response first = get("/photos?list-type=2&max-keys=2");
        assertThat(first.body).contains("<IsTruncated>true</IsTruncated>")
                .contains("<NextContinuationToken>");
        String token = between(first.body, "<NextContinuationToken>", "</NextContinuationToken>");

        Response second = get("/photos?list-type=2&max-keys=2&continuation-token=" + token);
        assertThat(second.body).contains("<Key>k3</Key>")
                .contains("<IsTruncated>false</IsTruncated>");
    }

    @Test
    void listObjectsV1HonoursMarker() {
        put("/photos");
        for (String k : new String[]{"k1", "k2", "k3"}) {
            put("/photos/" + k, "v".getBytes(StandardCharsets.UTF_8), null);
        }
        // No list-type=2 -> V1 ListObjects: the cursor is `marker` and the response echoes <Marker>,
        // not a continuation token.
        Response first = get("/photos?max-keys=2");
        assertThat(first.body).contains("<Key>k1</Key>").contains("<Key>k2</Key>")
                .doesNotContain("<Key>k3</Key>")
                .contains("<IsTruncated>true</IsTruncated>")
                .contains("<Marker></Marker>")
                .doesNotContain("ContinuationToken");

        Response second = get("/photos?max-keys=2&marker=k2");
        assertThat(second.body).contains("<Key>k3</Key>")
                .doesNotContain("<Key>k1</Key>").doesNotContain("<Key>k2</Key>");
    }

    @Test
    void listObjectVersionsListsAndPaginatesByKeyMarker() {
        put("/photos");
        put("/photos/a.txt", "1".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/b.txt", "2".getBytes(StandardCharsets.UTF_8), null);

        Response all = get("/photos?versions");
        assertThat(all.status).isEqualTo(200);
        assertThat(all.body).contains("<ListVersionsResult")
                .contains("<Key>a.txt</Key>").contains("<Key>b.txt</Key>")
                .contains("<VersionId>null</VersionId>")
                .contains("<IsLatest>true</IsLatest>")
                .contains("<IsTruncated>false</IsTruncated>");

        // key-marker pagination lets a version-aware client drain the bucket key by key.
        Response page = get("/photos?versions&max-keys=1");
        assertThat(page.body).contains("<Key>a.txt</Key>").doesNotContain("<Key>b.txt</Key>")
                .contains("<IsTruncated>true</IsTruncated>")
                .contains("<NextKeyMarker>a.txt</NextKeyMarker>");
        Response next = get("/photos?versions&max-keys=1&key-marker=a.txt");
        assertThat(next.body).contains("<Key>b.txt</Key>").doesNotContain("<Key>a.txt</Key>");
    }

    @Test
    void batchDeleteObjects() {
        put("/photos");
        put("/photos/a.txt", "1".getBytes(StandardCharsets.UTF_8), null);
        put("/photos/b.txt", "2".getBytes(StandardCharsets.UTF_8), null);
        String body = "<Delete><Object><Key>a.txt</Key></Object>"
                + "<Object><Key>b.txt</Key></Object></Delete>";
        Response r = exchange(HttpMethod.POST, "/photos?delete",
                body.getBytes(StandardCharsets.UTF_8), null);
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).contains("<Deleted><Key>a.txt</Key></Deleted>")
                .contains("<Deleted><Key>b.txt</Key></Deleted>");
        assertThat(get("/photos/a.txt").status).isEqualTo(404);
    }

    @Test
    void batchDeleteQuietModeOmitsSuccesses() {
        put("/photos");
        put("/photos/a.txt", "1".getBytes(StandardCharsets.UTF_8), null);
        String body = "<Delete><Quiet>true</Quiet><Object><Key>a.txt</Key></Object></Delete>";
        Response r = exchange(HttpMethod.POST, "/photos?delete",
                body.getBytes(StandardCharsets.UTF_8), null);
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).contains("<DeleteResult").doesNotContain("<Deleted>");
    }

    @Test
    void batchDeleteOnMissingOrDeletedBucketIsNoSuchBucket() {
        byte[] body = "<Delete><Object><Key>a.txt</Key></Object></Delete>"
                .getBytes(StandardCharsets.UTF_8);
        Response missing = exchange(HttpMethod.POST, "/missing?delete", body, null);
        assertThat(missing.status).isEqualTo(404);
        assertThat(missing.body).contains("NoSuchBucket");
        put("/gone");
        delete("/gone");
        Response gone = exchange(HttpMethod.POST, "/gone?delete", body, null);
        assertThat(gone.status).isEqualTo(404);
        assertThat(gone.body).contains("NoSuchBucket");
    }

    // ---- subresources & unsupported --------------------------------------------------------

    @Test
    void cannedSubresources() {
        put("/photos");
        assertThat(get("/photos?location").body).contains("LocationConstraint");
        assertThat(get("/photos?versioning").body).contains("VersioningConfiguration");
        assertThat(get("/photos?acl").body).contains("AccessControlPolicy");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos/victim?tagging&versionId=abc", "/photos/victim?retention",
        "/photos/victim?legal-hold", "/photos/victim?versionId=abc", "/photos/victim?Torrent"})
    void unsupportedObjectSubresourcePutLeavesObjectUnchanged(String uri) {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        Response r = put(uri, "<Tagging><TagSet/></Tagging>".getBytes(StandardCharsets.UTF_8), null);
        assertNotImplemented(r);
        assertThat(get("/photos/victim").body).isEqualTo("original");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos/victim?tagging&versionId=abc", "/photos/victim?versionId=abc",
        "/photos/victim?retention"})
    void unsupportedObjectSubresourceDeleteLeavesObjectInPlace(String uri) {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        assertNotImplemented(delete(uri));
        assertThat(get("/photos/victim").body).isEqualTo("original");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos/victim?tagging&versionId=abc", "/photos/victim?versionId=abc",
        "/photos/victim?partNumber=2", "/photos/victim?partNumber=x",
        "/photos/victim?partNumber=1&partNumber=2", "/photos/victim?attributes",
        "/photos/victim?renameObject"})
    void unsupportedObjectSubresourceGetDoesNotReturnObjectBytes(String uri) {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        Response r = get(uri);
        assertNotImplemented(r);
        assertThat(r.body).doesNotContain("original");
        assertThat(head(uri).status).isEqualTo(501);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?policy", "/photos?tagging", "/photos?cors",
        "/photos?lifecycle", "/photos?website", "/photos?encryption"})
    void unsupportedBucketSubresourceDeleteKeepsBucket(String uri) {
        put("/photos");
        assertNotImplemented(delete(uri));
        assertThat(head("/photos").status).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?policy", "/photos?versioning", "/photos?lifecycle",
        "/photos?cors", "/photos?object-lock", "/photos?publicAccessBlock"})
    void unsupportedBucketSubresourcePutIsNotCreateBucket(String uri) {
        put("/photos");
        assertNotImplemented(put(uri, "<X/>".getBytes(StandardCharsets.UTF_8), null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?policy", "/photos?tagging", "/photos?cors",
        "/photos?ownershipControls"})
    void unsupportedBucketSubresourceGetIsNotAListing(String uri) {
        put("/photos");
        Response r = get(uri);
        assertNotImplemented(r);
        assertThat(r.body).doesNotContain("ListBucketResult");
    }

    @Test
    void nullVersionIdAddressesTheLiveObject() {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        assertThat(get("/photos/victim?versionId=null").body).isEqualTo("original");
        assertThat(head("/photos/victim?versionId=null").status).isEqualTo(200);
        assertThat(delete("/photos/victim?versionId=null").status).isEqualTo(204);
        assertThat(get("/photos/victim").status).isEqualTo(404);
        // PUT does not take a version id; it stays unsupported rather than writing the object.
        assertNotImplemented(put("/photos/victim?versionId=null",
                "x".getBytes(StandardCharsets.UTF_8), null));
        assertThat(get("/photos/victim").status).isEqualTo(404);
    }

    @Test
    void firstPartOfAnObjectIsTheWholeObject() {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        Response g = get("/photos/victim?partNumber=1");
        assertThat(g.status).isEqualTo(200);
        assertThat(g.body).isEqualTo("original");
        assertThat(g.header("x-amz-mp-parts-count")).isNull();
        Response h = head("/photos/victim?partNumber=1");
        assertThat(h.status).isEqualTo(200);
        assertThat(h.header(HttpHeaderNames.CONTENT_LENGTH)).isEqualTo("8");
        // Only reads accept it: PUT/DELETE ?partNumber=1 are not part reads.
        assertNotImplemented(put("/photos/victim?partNumber=1",
                "x".getBytes(StandardCharsets.UTF_8), null));
        assertNotImplemented(delete("/photos/victim?partNumber=1"));
        assertThat(get("/photos/victim").body).isEqualTo("original");
    }

    @Test
    void partNumberWithUploadIdIsNotStripped() {
        put("/photos");
        put("/photos/victim", "original".getBytes(StandardCharsets.UTF_8), null);
        assertNotImplemented(get("/photos/victim?uploadId=u&partNumber=1"));
    }

    @Test
    void copySourceNullVersionCopiesTheLiveObject() {
        put("/photos");
        put("/photos/cat.txt", "meow".getBytes(StandardCharsets.UTF_8), null);
        Response c = put("/photos/copy.txt", new byte[0],
                h -> h.set("x-amz-copy-source", "/photos/cat.txt?versionId=null"));
        assertThat(c.status).isEqualTo(200);
        assertThat(get("/photos/copy.txt").body).isEqualTo("meow");
    }

    @Test
    void renameObjectDoesNotOverwriteTheDestination() {
        put("/photos");
        put("/photos/dst", "original".getBytes(StandardCharsets.UTF_8), null);
        assertNotImplemented(put("/photos/dst?renameObject", new byte[0],
                h -> h.set("x-amz-rename-source", "/photos/src")));
        assertThat(get("/photos/dst").body).isEqualTo("original");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?metadataTable", "/photos?metadataConfiguration",
        "/photos?abac"})
    void newerBucketSubresourceDeleteKeepsBucket(String uri) {
        put("/photos");
        assertNotImplemented(delete(uri));
        assertThat(head("/photos").status).isEqualTo(200);
    }

    @Test
    void ordinaryQueryParametersStillReachDataOperations() {
        put("/photos");
        put("/photos/a.txt", "1".getBytes(StandardCharsets.UTF_8), null);
        assertThat(get("/photos?list-type=2&prefix=a&max-keys=10&encoding-type=url&fetch-owner=true")
                .body).contains("<Key>a.txt</Key>");
        assertThat(get("/photos/a.txt?response-content-type=text/plain&x-id=GetObject").body)
                .isEqualTo("1");
        assertThat(put("/photos/b.txt?x-id=PutObject", "2".getBytes(StandardCharsets.UTF_8), null)
                .status).isEqualTo(200);
    }

    private static void assertNotImplemented(Response r) {
        assertThat(r.status).isEqualTo(501);
        assertThat(r.body).contains("<Error>").contains("<Code>NotImplemented</Code>");
    }

    @Test
    void cannedSubresourcesOfMissingOrDeletedBucketAreNoSuchBucket() {
        for (String sub : new String[] {"?location", "?versioning"}) {
            Response missing = get("/missing" + sub);
            assertThat(missing.status).isEqualTo(404);
            assertThat(missing.body).contains("NoSuchBucket");
        }
        put("/gone");
        assertThat(delete("/gone").status).isEqualTo(204);
        for (String sub : new String[] {"?location", "?versioning"}) {
            Response deleted = get("/gone" + sub);
            assertThat(deleted.status).isEqualTo(404);
            assertThat(deleted.body).contains("NoSuchBucket");
        }
    }

    @Test
    void unsupportedMethodReturns501() {
        Response r = exchange(HttpMethod.PATCH, "/photos/x", new byte[0], null);
        assertThat(r.status).isEqualTo(501);
    }

    @Test
    void everyResponseCarriesRequestId() {
        assertThat(get("/").header("x-amz-request-id")).isNotBlank();
    }

    @Test
    void listBucketsWhenEmpty() {
        Response r = get("/");
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).contains("<ListAllMyBucketsResult").doesNotContain("<Name>");
    }

    @Test
    void putExceedingMaxObjectBytesReturns400() {
        put("/photos");
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        p.setProperty("s3.max-object-bytes", "4");
        S3GatewayConfig tiny = S3GatewayConfig.fromProperties(p, java.util.Map.of());
        EmbeddedChannel ch = new EmbeddedChannel(new S3Handler(store, tiny));
        DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.PUT,
                "/photos/big.bin", Unpooled.wrappedBuffer("too many bytes".getBytes(StandardCharsets.UTF_8)));
        ch.writeInbound(req);
        Response r = Response.capture(ch.readOutbound());
        ch.finishAndReleaseAll();
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>EntityTooLarge</Code>");
    }

    @Test
    void malformedCopySourceReturns400() {
        put("/photos");
        Response r = put("/photos/dst.txt", new byte[0], h -> h.set("x-amz-copy-source", "no-slash-here"));
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>InvalidArgument</Code>");
    }

    // ---- range GET -------------------------------------------------------------------------

    @Test
    void rangeGetReturns206WithContentRange() {
        put("/photos");
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8); // 14 bytes
        put("/photos/hello.txt", data, h -> h.set(HttpHeaderNames.CONTENT_TYPE, "text/plain"));

        Response r = exchange(HttpMethod.GET, "/photos/hello.txt", null,
                h -> h.set(HttpHeaderNames.RANGE, "bytes=6-9"));
        assertThat(r.status).isEqualTo(206);
        assertThat(r.body).isEqualTo("cand");
        assertThat(r.header(HttpHeaderNames.CONTENT_RANGE)).isEqualTo("bytes 6-9/14");
        assertThat(r.header(HttpHeaderNames.ACCEPT_RANGES)).isEqualTo("bytes");
    }

    @Test
    void rangeGetOpenEndedTailRange() {
        put("/photos");
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8);
        put("/photos/hello.txt", data, null);

        Response r = exchange(HttpMethod.GET, "/photos/hello.txt", null,
                h -> h.set(HttpHeaderNames.RANGE, "bytes=6-"));
        assertThat(r.status).isEqualTo(206);
        assertThat(r.body).isEqualTo("candybox");
        assertThat(r.header(HttpHeaderNames.CONTENT_RANGE)).isEqualTo("bytes 6-13/14");
    }

    @Test
    void rangeGetSuffixRange() {
        put("/photos");
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8);
        put("/photos/hello.txt", data, null);

        Response r = exchange(HttpMethod.GET, "/photos/hello.txt", null,
                h -> h.set(HttpHeaderNames.RANGE, "bytes=-3"));
        assertThat(r.status).isEqualTo(206);
        assertThat(r.body).isEqualTo("box");
        assertThat(r.header(HttpHeaderNames.CONTENT_RANGE)).isEqualTo("bytes 11-13/14");
    }

    @Test
    void rangeGetBeyondEndReturns416() {
        put("/photos");
        byte[] data = "abc".getBytes(StandardCharsets.UTF_8);
        put("/photos/short", data, null);

        Response r = exchange(HttpMethod.GET, "/photos/short", null,
                h -> h.set(HttpHeaderNames.RANGE, "bytes=100-200"));
        assertThat(r.status).isEqualTo(416);
        assertThat(r.body).contains("<Code>InvalidRange</Code>");
    }

    @Test
    void rangeGetMultiRangeReturns501() {
        put("/photos");
        put("/photos/hello.txt", "hello candybox".getBytes(StandardCharsets.UTF_8), null);

        Response r = exchange(HttpMethod.GET, "/photos/hello.txt", null,
                h -> h.set(HttpHeaderNames.RANGE, "bytes=0-3,6-9"));
        assertThat(r.status).isEqualTo(501);
        assertThat(r.body).contains("<Code>NotImplemented</Code>");
    }

    @Test
    void unparseableRangeFallsBackToFull200() {
        put("/photos");
        byte[] data = "hello candybox".getBytes(StandardCharsets.UTF_8);
        put("/photos/hello.txt", data, null);

        Response r = exchange(HttpMethod.GET, "/photos/hello.txt", null,
                h -> h.set(HttpHeaderNames.RANGE, "lemons=0-3"));
        assertThat(r.status).isEqualTo(200);
        assertThat(r.body).isEqualTo("hello candybox");
        assertThat(r.header(HttpHeaderNames.CONTENT_RANGE)).isNull();
    }

    // ---- multipart upload ------------------------------------------------------------------

    @Test
    void multipartUploadRoundTripStitchesPartsTogether() {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/big.bin?uploads", new byte[0], null);
        assertThat(create.status).isEqualTo(200);
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");

        Response p1 = exchange(HttpMethod.PUT,
                "/photos/big.bin?partNumber=1&uploadId=" + uploadId,
                "hello ".getBytes(StandardCharsets.UTF_8), null);
        Response p2 = exchange(HttpMethod.PUT,
                "/photos/big.bin?partNumber=2&uploadId=" + uploadId,
                "candy".getBytes(StandardCharsets.UTF_8), null);
        Response p3 = exchange(HttpMethod.PUT,
                "/photos/big.bin?partNumber=3&uploadId=" + uploadId,
                "box".getBytes(StandardCharsets.UTF_8), null);
        assertThat(p1.status).isEqualTo(200);
        String etag1 = p1.etag();
        String etag2 = p2.etag();
        String etag3 = p3.etag();
        assertThat(etag1).isNotBlank();

        String completeBody = "<CompleteMultipartUpload>"
                + "<Part><PartNumber>1</PartNumber><ETag>" + etag1 + "</ETag></Part>"
                + "<Part><PartNumber>2</PartNumber><ETag>" + etag2 + "</ETag></Part>"
                + "<Part><PartNumber>3</PartNumber><ETag>" + etag3 + "</ETag></Part>"
                + "</CompleteMultipartUpload>";
        Response complete = exchange(HttpMethod.POST,
                "/photos/big.bin?uploadId=" + uploadId,
                completeBody.getBytes(StandardCharsets.UTF_8), null);
        assertThat(complete.status).isEqualTo(200);
        assertThat(complete.body).contains("<CompleteMultipartUploadResult");

        // Subsequent GET sees the assembled object.
        Response g = get("/photos/big.bin");
        assertThat(g.status).isEqualTo(200);
        assertThat(g.body).isEqualTo("hello candybox");
    }

    @Test
    void multipartEtagIsTheSameFromCompleteHeadGetListAndCopy() {
        put("/photos");
        String uploadId = between(exchange(HttpMethod.POST, "/photos/mp.bin?uploads", new byte[0],
                null).body, "<UploadId>", "</UploadId>");
        String p1 = exchange(HttpMethod.PUT, "/photos/mp.bin?partNumber=1&uploadId=" + uploadId,
                "hello ".getBytes(StandardCharsets.UTF_8), null).etag();
        String p2 = exchange(HttpMethod.PUT, "/photos/mp.bin?partNumber=2&uploadId=" + uploadId,
                "candy".getBytes(StandardCharsets.UTF_8), null).etag();
        Response complete = exchange(HttpMethod.POST, "/photos/mp.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload>"
                        + "<Part><PartNumber>1</PartNumber><ETag>" + p1 + "</ETag></Part>"
                        + "<Part><PartNumber>2</PartNumber><ETag>" + p2 + "</ETag></Part>"
                        + "</CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8), null);
        assertThat(complete.status).isEqualTo(200);
        String etag = between(complete.body, "<ETag>", "</ETag>");
        // Each part ETag is the part's MD5, and the object's is AWS's MD5(part MD5s)-N.
        assertThat(p1).isEqualTo(quotedMd5("hello ".getBytes(StandardCharsets.UTF_8)));
        assertThat(p2).isEqualTo(quotedMd5("candy".getBytes(StandardCharsets.UTF_8)));
        assertThat(etag).isEqualTo(awsMultipartEtag("hello ", "candy"));

        assertThat(head("/photos/mp.bin").etag()).isEqualTo(etag);
        assertThat(get("/photos/mp.bin").etag()).isEqualTo(etag);
        Response ranged = exchange(HttpMethod.GET, "/photos/mp.bin", new byte[0],
                h -> h.set(HttpHeaderNames.RANGE, "bytes=0-4"));
        assertThat(ranged.status).isEqualTo(206);
        assertThat(ranged.etag()).isEqualTo(etag);
        assertThat(get("/photos?list-type=2").body).contains("<ETag>" + etag + "</ETag>");
        assertThat(get("/photos").body).contains("<ETag>" + etag + "</ETag>");
        assertThat(get("/photos?versions").body).contains("<ETag>" + etag + "</ETag>");

        // A zero-copy CopyObject shares the parts, so the copy keeps the multipart ETag.
        Response copy = put("/photos/mp-copy.bin", new byte[0],
                h -> h.set("x-amz-copy-source", "/photos/mp.bin"));
        assertThat(copy.status).isEqualTo(200);
        assertThat(copy.body).contains("<ETag>" + etag + "</ETag>");
        assertThat(head("/photos/mp-copy.bin").etag()).isEqualTo(etag);
    }

    /** The quoted hex MD5 of {@code data}, computed independently of {@link Etag}. */
    private static String quotedMd5(byte[] data) {
        try {
            return "\"" + java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("MD5").digest(data)) + "\"";
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    /** AWS's multipart ETag: hex MD5 of the concatenated binary part MD5s, then "-N". */
    private static String awsMultipartEtag(String... parts) {
        try {
            java.security.MessageDigest outer = java.security.MessageDigest.getInstance("MD5");
            for (String part : parts) {
                outer.update(java.security.MessageDigest.getInstance("MD5")
                        .digest(part.getBytes(StandardCharsets.UTF_8)));
            }
            return "\"" + java.util.HexFormat.of().formatHex(outer.digest()) + "-" + parts.length
                    + "\"";
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void plainPutEtagIsTheBodyMd5AndAOnePartUploadKeepsTheMinusOneSuffix() {
        put("/photos");
        Response plain = put("/photos/plain.txt", "meow".getBytes(StandardCharsets.UTF_8), null);
        String uploadId = between(exchange(HttpMethod.POST, "/photos/one.bin?uploads", new byte[0],
                null).body, "<UploadId>", "</UploadId>");
        String p1 = exchange(HttpMethod.PUT, "/photos/one.bin?partNumber=1&uploadId=" + uploadId,
                "meow".getBytes(StandardCharsets.UTF_8), null).etag();
        Response complete = exchange(HttpMethod.POST, "/photos/one.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + p1
                        + "</ETag></Part></CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8),
                null);
        // A plain PUT's ETag is the body's MD5 (what AWS SDK v1 checks), and so is the part's.
        String md5 = quotedMd5("meow".getBytes(StandardCharsets.UTF_8));
        assertThat(plain.etag()).isEqualTo(md5);
        assertThat(head("/photos/plain.txt").etag()).isEqualTo(md5);
        assertThat(get("/photos/plain.txt").etag()).isEqualTo(md5);
        assertThat(p1).isEqualTo(md5);
        // As on AWS, a one-part multipart upload is MD5(part MD5)-1 everywhere, so clients that
        // treat a "-" as "multipart, don't compare to the body MD5" skip the check.
        String multi = awsMultipartEtag("meow");
        assertThat(between(complete.body, "<ETag>", "</ETag>")).isEqualTo(multi);
        assertThat(head("/photos/one.bin").etag()).isEqualTo(multi);
        String list = get("/photos?list-type=2").body;
        assertThat(list).contains("<Key>one.bin</Key>").contains("<ETag>" + multi + "</ETag>")
                .contains("<ETag>" + md5 + "</ETag>");
    }

    @Test
    void objectsAndPartsWrittenBeforeStoredEtagsKeepTheirCrcFormEtag() {
        put("/photos");
        store.legacyEtags = true; // written by a node that predates stored ETags
        byte[] old = "legacy bytes".getBytes(StandardCharsets.UTF_8);
        put("/photos/old.txt", old, null);
        String uploadId = between(exchange(HttpMethod.POST, "/photos/mp-old.bin?uploads",
                new byte[0], null).body, "<UploadId>", "</UploadId>");
        String p1 = exchange(HttpMethod.PUT, "/photos/mp-old.bin?partNumber=1&uploadId=" + uploadId,
                "hello ".getBytes(StandardCharsets.UTF_8), null).etag();
        store.legacyEtags = false; // the node is upgraded; part 2 gets a recorded MD5
        String p2 = exchange(HttpMethod.PUT, "/photos/mp-old.bin?partNumber=2&uploadId=" + uploadId,
                "candy".getBytes(StandardCharsets.UTF_8), null).etag();

        String crcForm = Etag.of(Crc32c.of(old));
        assertThat(head("/photos/old.txt").etag()).isEqualTo(crcForm);
        assertThat(get("/photos?list-type=2").body).contains("<ETag>" + crcForm + "</ETag>");
        assertThat(p1).isEqualTo(Etag.of(Crc32c.of("hello ".getBytes(StandardCharsets.UTF_8))));
        assertThat(p2).isEqualTo(quotedMd5("candy".getBytes(StandardCharsets.UTF_8)));
        assertThat(get("/photos/mp-old.bin?uploadId=" + uploadId).body)
                .contains("<ETag>" + p1 + "</ETag>").contains("<ETag>" + p2 + "</ETag>");

        Response complete = exchange(HttpMethod.POST, "/photos/mp-old.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload>"
                        + "<Part><PartNumber>1</PartNumber><ETag>" + p1 + "</ETag></Part>"
                        + "<Part><PartNumber>2</PartNumber><ETag>" + p2 + "</ETag></Part>"
                        + "</CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8), null);
        assertThat(complete.status).isEqualTo(200);
        // A part without a recorded MD5 leaves the object with the CRC-derived multipart ETag.
        String etag = between(complete.body, "<ETag>", "</ETag>");
        assertThat(etag).startsWith("\"000000000000000000000000").endsWith("-2\"");
        assertThat(head("/photos/mp-old.bin").etag()).isEqualTo(etag);
    }

    @Test
    void completionAcceptsACrcFormPartEtagFromAnOlderGatewayButNotAWrongMd5() {
        put("/photos");
        String uploadId = between(exchange(HttpMethod.POST, "/photos/roll.bin?uploads",
                new byte[0], null).body, "<UploadId>", "</UploadId>");
        byte[] data = "rolling".getBytes(StandardCharsets.UTF_8);
        Response part = exchange(HttpMethod.PUT, "/photos/roll.bin?partNumber=1&uploadId=" + uploadId,
                data, null);
        assertThat(part.etag()).isEqualTo(quotedMd5(data));

        String wrongMd5 = quotedMd5("other".getBytes(StandardCharsets.UTF_8));
        Response rejected = exchange(HttpMethod.POST, "/photos/roll.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + wrongMd5
                        + "</ETag></Part></CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8),
                null);
        assertThat(rejected.status).isEqualTo(400);
        assertThat(get("/photos/roll.bin").status).isEqualTo(404);

        // An older gateway returned the CRC-form ETag for the same part; it still completes.
        Response complete = exchange(HttpMethod.POST, "/photos/roll.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
                        + Etag.of(Crc32c.of(data))
                        + "</ETag></Part></CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8),
                null);
        assertThat(complete.status).isEqualTo(200);
        assertThat(between(complete.body, "<ETag>", "</ETag>")).isEqualTo(awsMultipartEtag("rolling"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"zzzzzzzz", "abc", "\"zzzzzzzz\"", "\"abc\""})
    void unrecognizedCompletionEtagReturnsInvalidPartAndPreservesUpload(String etag) {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/draft?uploads", new byte[0], null);
        assertThat(create.status).isEqualTo(200);
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        String uploadPath = "/photos/draft?uploadId=" + uploadId;
        Response part = exchange(HttpMethod.PUT, uploadPath + "&partNumber=1",
                "abc".getBytes(StandardCharsets.UTF_8), null);
        assertThat(part.status).isEqualTo(200);

        String completion = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
                + etag + "</ETag></Part></CompleteMultipartUpload>";
        Response rejected = exchange(HttpMethod.POST, uploadPath,
                completion.getBytes(StandardCharsets.UTF_8), null);
        assertThat(rejected.status).isEqualTo(400);
        assertThat(rejected.body).contains("<Code>InvalidPart</Code>");
        assertThat(get("/photos/draft").status).isEqualTo(404);
        Response listed = get(uploadPath);
        assertThat(listed.status).isEqualTo(200);
        assertThat(listed.body).contains("<PartNumber>1</PartNumber>");

        String retry = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
                + part.etag() + "</ETag></Part></CompleteMultipartUpload>";
        Response completed = exchange(HttpMethod.POST, uploadPath,
                retry.getBytes(StandardCharsets.UTF_8), null);
        assertThat(completed.status).isEqualTo(200);
        Response object = get("/photos/draft");
        assertThat(object.status).isEqualTo(200);
        assertThat(object.body).isEqualTo("abc");
    }

    @Test
    void missingCompletionEtagRetainsValidationAndPreservesUpload() {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/draft?uploads", new byte[0], null);
        assertThat(create.status).isEqualTo(200);
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        String uploadPath = "/photos/draft?uploadId=" + uploadId;
        Response part = exchange(HttpMethod.PUT, uploadPath + "&partNumber=1",
                "abc".getBytes(StandardCharsets.UTF_8), null);
        assertThat(part.status).isEqualTo(200);

        String completion = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                + "</Part></CompleteMultipartUpload>";
        Response rejected = exchange(HttpMethod.POST, uploadPath,
                completion.getBytes(StandardCharsets.UTF_8), null);
        assertThat(rejected.status).isEqualTo(400);
        assertThat(rejected.body).contains("<Code>InvalidArgument</Code>")
                .contains("<Message>Missing ETag</Message>");
        assertThat(get("/photos/draft").status).isEqualTo(404);

        String retry = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
                + part.etag() + "</ETag></Part></CompleteMultipartUpload>";
        Response completed = exchange(HttpMethod.POST, uploadPath,
                retry.getBytes(StandardCharsets.UTF_8), null);
        assertThat(completed.status).isEqualTo(200);
        Response object = get("/photos/draft");
        assertThat(object.status).isEqualTo(200);
        assertThat(object.body).isEqualTo("abc");
    }

    @Test
    void abortMultipartUploadDropsTheInFlightUpload() {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/draft?uploads", new byte[0], null);
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        exchange(HttpMethod.PUT, "/photos/draft?partNumber=1&uploadId=" + uploadId,
                "abc".getBytes(StandardCharsets.UTF_8), null);

        Response abort = exchange(HttpMethod.DELETE, "/photos/draft?uploadId=" + uploadId,
                new byte[0], null);
        assertThat(abort.status).isEqualTo(204);

        // GET on the never-completed key is a 404.
        Response g = get("/photos/draft");
        assertThat(g.status).isEqualTo(404);
    }

    @Test
    void listMultipartUploadsReturnsInProgressUploadsAndListPartsReturnsRecordedParts() {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/movie.mp4?uploads", new byte[0], null);
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        exchange(HttpMethod.PUT, "/photos/movie.mp4?partNumber=1&uploadId=" + uploadId,
                "AAAAA".getBytes(StandardCharsets.UTF_8), null);
        exchange(HttpMethod.PUT, "/photos/movie.mp4?partNumber=2&uploadId=" + uploadId,
                "BBBBB".getBytes(StandardCharsets.UTF_8), null);

        Response listUploads = get("/photos/?uploads");
        assertThat(listUploads.status).isEqualTo(200);
        assertThat(listUploads.body).contains("<ListMultipartUploadsResult");
        assertThat(listUploads.body).contains("<UploadId>" + uploadId + "</UploadId>");
        assertThat(listUploads.body).contains("<Key>movie.mp4</Key>");

        Response listParts = get("/photos/movie.mp4?uploadId=" + uploadId);
        assertThat(listParts.status).isEqualTo(200);
        assertThat(listParts.body).contains("<PartNumber>1</PartNumber>");
        assertThat(listParts.body).contains("<PartNumber>2</PartNumber>");
        assertThat(listParts.body).contains("<Size>5</Size>");
    }

    @Test
    void putWithoutContentTypeDefaultsToOctetStream() {
        put("/photos");
        put("/photos/blob", "x".getBytes(StandardCharsets.UTF_8), null);
        assertThat(head("/photos/blob").header(HttpHeaderNames.CONTENT_TYPE))
                .isEqualTo("application/octet-stream");
    }

    // ---- standard object headers (#244) ------------------------------------------------------

    private static final Map<String, String> STANDARD_HEADERS = Map.of(
            "Cache-Control", "max-age=3600",
            "Content-Disposition", "attachment; filename=\"a b.txt\"",
            "Content-Encoding", "gzip",
            "Content-Language", "en-US",
            "Expires", "Thu, 01 Dec 2033 16:00:00 GMT");

    private static void assertStandardHeaders(Response r, Map<String, String> expected) {
        for (String name : STANDARD_HEADERS.keySet()) {
            assertThat(r.header(name)).as(name).isEqualTo(expected.get(name));
        }
    }

    @Test
    void putObjectStoresStandardHeadersAndGetAndHeadReturnThem() {
        put("/photos");
        Response p = put("/photos/doc.txt", "body".getBytes(StandardCharsets.UTF_8),
                h -> STANDARD_HEADERS.forEach(h::set));
        assertThat(p.status).as(p.body).isEqualTo(200);
        assertStandardHeaders(head("/photos/doc.txt"), STANDARD_HEADERS);
        Response g = get("/photos/doc.txt");
        assertThat(g.body).isEqualTo("body");
        assertStandardHeaders(g, STANDARD_HEADERS);
        Response ranged = exchange(HttpMethod.GET, "/photos/doc.txt", null,
                h -> h.set("Range", "bytes=1-2"));
        assertThat(ranged.status).isEqualTo(206);
        assertStandardHeaders(ranged, STANDARD_HEADERS);

        // A plain PUT stores none of them.
        put("/photos/plain.txt", "x".getBytes(StandardCharsets.UTF_8), null);
        assertStandardHeaders(head("/photos/plain.txt"), Map.of());
    }

    @Test
    void responseOverrideWithAControlCharacterIsInvalidArgumentNotA500() {
        put("/photos");
        put("/photos/doc.txt", "body".getBytes(StandardCharsets.UTF_8), null);
        for (String uri : List.of("/photos/doc.txt?response-content-disposition=a%0d%0aX-Injected:1",
                "/photos/doc.txt?response-cache-control=a%00b")) {
            for (Response r : List.of(get(uri), head(uri))) {
                assertThat(r.status).as(uri).isEqualTo(400);
                assertThat(r.header("X-Injected")).isNull();
            }
            assertThat(get(uri).body).contains("<Code>InvalidArgument</Code>");
        }
        // A tab is a legal header-value character.
        Response tab = get("/photos/doc.txt?response-content-disposition=a%09b");
        assertThat(tab.status).isEqualTo(200);
        assertThat(tab.header("Content-Disposition")).isEqualTo("a\tb");
    }

    @Test
    void oversizedStandardHeadersAreMetadataTooLarge() {
        put("/photos");
        Response r = put("/photos/big.txt", "x".getBytes(StandardCharsets.UTF_8),
                h -> h.set("Content-Disposition", "y".repeat(ObjectHeaders.MAX_BYTES)));
        assertThat(r.status).isEqualTo(400);
        assertThat(r.body).contains("<Code>MetadataTooLarge</Code>");
        assertThat(get("/photos/big.txt").status).isEqualTo(404);
    }

    @Test
    void notModifiedRepeatsCacheControlAndExpires() {
        put("/photos");
        put("/photos/doc.txt", "body".getBytes(StandardCharsets.UTF_8),
                h -> STANDARD_HEADERS.forEach(h::set));
        String etag = head("/photos/doc.txt").header("ETag");
        Response r = exchange(HttpMethod.GET, "/photos/doc.txt", null,
                h -> h.set("If-None-Match", etag));
        assertThat(r.status).isEqualTo(304);
        assertThat(r.header("Cache-Control")).isEqualTo("max-age=3600");
        assertThat(r.header("Expires")).isEqualTo("Thu, 01 Dec 2033 16:00:00 GMT");
        assertThat(r.header("Content-Disposition")).isNull();
    }

    @Test
    void awsChunkedIsNotStoredAsTheObjectsContentEncoding() {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1,
                HttpMethod.PUT, "/b/k");
        request.headers().set("Content-Encoding", "aws-chunked, gzip");
        request.headers().set("Content-Language", "");
        assertThat(S3Handler.objectHeaders(request).values())
                .isEqualTo(Map.of(ObjectHeaders.CONTENT_ENCODING, "gzip"));
        request.headers().set("Content-Encoding", "deflate, aws-chunked, gzip");
        assertThat(S3Handler.objectHeaders(request).get(ObjectHeaders.CONTENT_ENCODING))
                .isEqualTo("deflate, gzip");
        request.headers().set("Content-Encoding", "aws-chunked, aws-chunked");
        assertThat(S3Handler.objectHeaders(request).isEmpty()).isTrue();
        request.release();
    }

    @Test
    void multipartUploadAppliesTheHeadersGivenAtCreate() {
        put("/photos");
        Response create = exchange(HttpMethod.POST, "/photos/mp.bin?uploads", new byte[0],
                h -> h.set("Content-Language", "de-DE"));
        String uploadId = between(create.body, "<UploadId>", "</UploadId>");
        String p1 = exchange(HttpMethod.PUT, "/photos/mp.bin?partNumber=1&uploadId=" + uploadId,
                "hello".getBytes(StandardCharsets.UTF_8), null).etag();
        Response complete = exchange(HttpMethod.POST, "/photos/mp.bin?uploadId=" + uploadId,
                ("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + p1
                        + "</ETag></Part></CompleteMultipartUpload>").getBytes(StandardCharsets.UTF_8),
                null);
        assertThat(complete.status).as(complete.body).isEqualTo(200);
        assertStandardHeaders(head("/photos/mp.bin"), Map.of("Content-Language", "de-DE"));
    }

    @Test
    void copyKeepsTheSourceHeadersAndReplaceTakesTheRequests() {
        put("/photos");
        put("/photos/src.txt", "meow".getBytes(StandardCharsets.UTF_8),
                h -> STANDARD_HEADERS.forEach(h::set));
        // COPY (the default) ignores the request's headers.
        put("/photos/copy.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src.txt");
            h.set("Cache-Control", "no-cache");
        });
        assertStandardHeaders(head("/photos/copy.txt"), STANDARD_HEADERS);

        // REPLACE takes the request's, dropping the source's that are not repeated.
        Response replaced = put("/photos/replaced.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src.txt");
            h.set("x-amz-metadata-directive", "REPLACE");
            h.set("Cache-Control", "no-cache");
        });
        assertThat(replaced.status).as(replaced.body).isEqualTo(200);
        assertStandardHeaders(head("/photos/replaced.txt"), Map.of("Cache-Control", "no-cache"));

        // In place, a REPLACE with none clears them.
        put("/photos/src.txt", new byte[0], h -> {
            h.set("x-amz-copy-source", "/photos/src.txt");
            h.set("x-amz-metadata-directive", "REPLACE");
        });
        assertStandardHeaders(head("/photos/src.txt"), Map.of());
        assertThat(get("/photos/src.txt").body).isEqualTo("meow");
    }

    @Test
    void responseOverridesReplaceTheStoredHeadersOnGetAndHead() {
        put("/photos");
        put("/photos/doc.txt", "body".getBytes(StandardCharsets.UTF_8), h -> {
            h.set("Content-Type", "text/plain");
            h.set("Cache-Control", "max-age=60");
        });
        String query = "?response-content-type=application%2Fjson"
                + "&response-content-language=fr"
                + "&response-expires=Thu%2C%2001%20Dec%202033%2016%3A00%3A00%20GMT"
                + "&response-cache-control=no-store"
                + "&response-content-disposition=attachment%3B%20filename%3D%22a%20b.txt%22"
                + "&response-content-encoding=identity";
        for (Response r : List.of(get("/photos/doc.txt" + query), head("/photos/doc.txt" + query))) {
            assertThat(r.status).isEqualTo(200);
            assertThat(r.header("Content-Type")).isEqualTo("application/json");
            assertThat(r.header("Content-Language")).isEqualTo("fr");
            assertThat(r.header("Expires")).isEqualTo("Thu, 01 Dec 2033 16:00:00 GMT");
            assertThat(r.header("Cache-Control")).isEqualTo("no-store");
            assertThat(r.header("Content-Disposition")).isEqualTo("attachment; filename=\"a b.txt\"");
            assertThat(r.header("Content-Encoding")).isEqualTo("identity");
        }
        // The object itself is unchanged.
        Response plain = head("/photos/doc.txt");
        assertThat(plain.header("Content-Type")).isEqualTo("text/plain");
        assertThat(plain.header("Cache-Control")).isEqualTo("max-age=60");
        assertThat(plain.header("Content-Disposition")).isNull();
    }

    // ---- harness ---------------------------------------------------------------------------

    private static S3GatewayConfig config() {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        return S3GatewayConfig.fromProperties(p, java.util.Map.of());
    }

    private Response get(String uri) {
        return exchange(HttpMethod.GET, uri, null, null);
    }

    private Response head(String uri) {
        return exchange(HttpMethod.HEAD, uri, null, null);
    }

    private Response delete(String uri) {
        return exchange(HttpMethod.DELETE, uri, null, null);
    }

    private Response put(String uri) {
        return exchange(HttpMethod.PUT, uri, new byte[0], null);
    }

    private Response put(String uri, byte[] body, Consumer<HttpHeaders> headers) {
        return exchange(HttpMethod.PUT, uri, body, headers);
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
        Response captured = Response.capture(response);
        channel.finishAndReleaseAll();
        return captured;
    }

    private static String between(String s, String start, String end) {
        int a = s.indexOf(start) + start.length();
        return s.substring(a, s.indexOf(end, a));
    }

    private static final class Response {
        final int status;
        final String body;
        private final HttpHeaders headers;

        private Response(int status, String body, HttpHeaders headers) {
            this.status = status;
            this.body = body;
            this.headers = headers;
        }

        static Response capture(FullHttpResponse r) {
            String body = r.content().toString(StandardCharsets.UTF_8);
            HttpHeaders headers = r.headers().copy();
            int status = r.status().code();
            r.release();
            return new Response(status, body, headers);
        }

        String header(CharSequence name) {
            return headers.get(name);
        }

        String etag() {
            return headers.get(HttpHeaderNames.ETAG);
        }
    }
}
