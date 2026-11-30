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

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.TreeMap;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.S3Key;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Clients sign the AWS canonical form ({@code UriEncode} of the decoded path and query) but may
 * put a less-encoded form on the wire. Each request here is signed over a canonical request
 * written out literally, the way the client computes it, and then sent in both a minimally
 * encoded and a fully encoded wire form: the gateway must verify both.
 */
class S3AuthenticatorCanonicalizationTest {
    private static final long NOW = 1_750_000_000_000L;
    private static final String DATE = SigV4.AMZ_DATE.format(Instant.ofEpochMilli(NOW));
    private static final String HOST = "127.0.0.1:9711";
    private static final S3Key KEY =
            new S3Key("AKIAALICE", "alice-secret", Principal.user("alice"));
    private static final SigV4.Credential CREDENTIAL =
            new SigV4.Credential(KEY.accessKeyId(), DATE.substring(0, 8), "us-east-1", "s3");

    private final S3Authenticator authenticator = new S3Authenticator(true, true,
            id -> KEY.accessKeyId().equals(id) ? Optional.of(KEY) : Optional.empty(), "us-east-1",
            new ManualClock(NOW));

    @Test
    void listingWithRawSlashesInQueryVerifies() {
        String canonicalPath = "/photos";
        String canonicalQuery = "delimiter=%2F&list-type=2&prefix=a%2Fb%2F";
        String signature = headerSignature("GET", canonicalPath, canonicalQuery);
        for (String uri : new String[] {
            "/photos?list-type=2&prefix=a/b/&delimiter=/",          // OpenDAL / reqsign
            "/photos?list-type=2&prefix=a%2Fb%2F&delimiter=%2F",    // botocore / AWS SDKs
            "/photos?list-type=2&prefix=a%2fb%2f&delimiter=%2f",    // lowercase hex
        }) {
            assertThat(authenticator.authenticate(headerSigned("GET", uri, signature)).principal())
                    .as(uri).isEqualTo(KEY.principal());
        }
    }

    @Test
    void keyWithRawReservedCharactersInPathVerifies() {
        String canonicalPath = "/photos/x%20%21%40%23%24%25%5E%26%28%29_%2B-%3D%3B%27%2C%2A.txt";
        String signature = headerSignature("PUT", canonicalPath, "");
        for (String uri : new String[] {
            "/photos/x%20!%40%23%24%25%5E%26()_%2B-%3D%3B'%2C*.txt",    // OpenDAL
            "/photos/x%20!@%23$%25%5E&()_%2B-=;',*.txt",                // minimal
            canonicalPath,                                              // fully encoded
        }) {
            assertThat(authenticator.authenticate(headerSigned("PUT", uri, signature)).principal())
                    .as(uri).isEqualTo(KEY.principal());
        }
    }

    @Test
    void formEncodedSpaceInQueryVerifies() {
        String signature = headerSignature("GET", "/photos", "prefix=a%20b");
        for (String uri : new String[] {"/photos?prefix=a+b", "/photos?prefix=a%20b"}) {
            assertThat(authenticator.authenticate(headerSigned("GET", uri, signature)).principal())
                    .as(uri).isEqualTo(KEY.principal());
        }
        // A literal plus is a different value and must not verify against the space signature.
        assertThatThrownBy(() -> authenticator.authenticate(
                headerSigned("GET", "/photos?prefix=a%2Bb", signature)))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH));
    }

    @Test
    void differentDecodedValueStillFailsVerification() {
        String signature = headerSignature("GET", "/photos", "prefix=a%2Fb%2F");
        assertThatThrownBy(() -> authenticator.authenticate(
                headerSigned("GET", "/photos?prefix=a/c/", signature)))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH));
    }

    @Test
    void presignedUrlWithRawReservedCharactersVerifies() {
        String scope = KEY.accessKeyId() + "%2F" + CREDENTIAL.scope().replace("/", "%2F");
        String canonicalPath = "/photos/a%21%27%28%29b";
        String canonicalQuery = "X-Amz-Algorithm=" + SigV4.ALGORITHM
                + "&X-Amz-Credential=" + scope + "&X-Amz-Date=" + DATE
                + "&X-Amz-Expires=300&X-Amz-SignedHeaders=host&prefix=a%2Fb";
        String canonical = "GET\n" + canonicalPath + "\n" + canonicalQuery + "\nhost:" + HOST
                + "\n\nhost\n" + SigV4.UNSIGNED_PAYLOAD;
        String signature = sign(canonical);
        String rawCredential = KEY.accessKeyId() + "/" + CREDENTIAL.scope();
        for (String uri : new String[] {
            "/photos/a!'()b?X-Amz-Algorithm=" + SigV4.ALGORITHM + "&X-Amz-Credential="
                    + rawCredential + "&X-Amz-Date=" + DATE
                    + "&X-Amz-Expires=300&X-Amz-SignedHeaders=host&prefix=a/b"
                    + "&X-Amz-Signature=" + signature,
            canonicalPath + "?" + canonicalQuery + "&X-Amz-Signature=" + signature,
        }) {
            assertThat(authenticator.authenticate(request("GET", uri)).principal())
                    .as(uri).isEqualTo(KEY.principal());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?prefix=%G1", "/photos?prefix=a%A", "/photos/a%ZZb",
        "/photos/a%"})
    void malformedEscapeInSignedRequestIsBadRequest(String uri) {
        Response response = exchange(headerSigned("GET", uri, "0".repeat(64)));
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidArgument</Code>")
                .contains("Malformed percent-escape");
    }

    @Test
    void malformedQueryEscapeInAnonymousRequestIsBadRequest() {
        Response response = exchange(request("GET", "/photos?prefix=%G1"));
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidArgument</Code>");
    }

    @Test
    void malformedEscapeInPresignedCredentialIsBadRequest() {
        String uri = "/photos?X-Amz-Algorithm=" + SigV4.ALGORITHM
                + "&X-Amz-Credential=AKIAALICE%ZZ&X-Amz-Date=" + DATE
                + "&X-Amz-Expires=300&X-Amz-SignedHeaders=host&X-Amz-Signature=" + "0".repeat(64);
        Response response = exchange(request("GET", uri));
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidArgument</Code>");
    }

    @Test
    void rawSemicolonInQueryIsAnOrdinaryCharacterWhenRouting() {
        // Signed for prefix "x;acl"; a raw ';' must not split off an "acl" subresource.
        String signature = headerSignature("GET", "/photos", "list-type=2&prefix=x%3Bacl");
        for (String uri : new String[] {"/photos?list-type=2&prefix=x;acl",
            "/photos?list-type=2&prefix=x%3Bacl"}) {
            Response response = exchange(headerSigned("GET", uri, signature));
            assertThat(response.status()).as(uri).isEqualTo(200);
            assertThat(response.body()).as(uri).contains("<ListBucketResult")
                    .contains("<Prefix>x;acl</Prefix>");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos/key#suffix", "/photos?prefix=a#x&max-keys=1"})
    void fragmentInRequestTargetIsBadRequest(String uri) {
        // The signature covers what follows '#', but routing would stop at it.
        String canonicalPath = uri.startsWith("/photos/") ? "/photos/key%23suffix" : "/photos";
        String canonicalQuery = uri.startsWith("/photos/") ? "" : "max-keys=1&prefix=a%23x";
        String signature = headerSignature("PUT", canonicalPath, canonicalQuery);
        Response signed = exchange(headerSigned("PUT", uri, signature));
        assertThat(signed.status()).isEqualTo(400);
        assertThat(signed.body()).contains("<Code>InvalidArgument</Code>").contains("'#'");
        assertThat(exchange(request("PUT", uri)).status()).isEqualTo(400);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos?=acl", "/photos?list-type=2&=acl", "/photos?=x&prefix=p"})
    void emptyQueryParameterNameIsBadRequest(String uri) {
        // SigV4 signs "=acl" as a nameless value; the router would read an "acl" subresource.
        assertThat(SigV4.rawQueryParams(uri)).containsKey("");
        assertThat(S3Handler.requestTarget(uri).parameters()).doesNotContainKey("");
        Response response = exchange(request("GET", uri));
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidArgument</Code>").contains("empty name");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/photos/caf\u00e9", "/photos?prefix=caf\u00e9", "/photos/a\u007fb"})
    void rawNonAsciiOrControlCharacterInRequestTargetIsBadRequest(String uri) {
        Response response = exchange(request("GET", uri));
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidArgument</Code>");
    }

    /**
     * The router must read the same request the signature covers: for every accepted wire form,
     * routing the wire form and routing its canonical form give the same bucket, key and query.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "/photos?list-type=2&prefix=a/b/&delimiter=/",
        "/photos?list-type=2&prefix=x;acl",
        "/photos?list-type=2&prefix=a+b&start-after=%2B",
        "/photos?prefix=a=b&acl&uploads=",
        "/photos?a%26b=c%3Dd&a=1&a=0",
        "/photos/x%20!%40%23%24%25%5E%26()_%2B-%3D%3B'%2C*.txt?uploadId=u;1",
        "/photos/a//b/./c/../d+e?partNumber=1&uploadId=x%2Fy",
        "/photos/a%2Fb%2fc",
        "/photos/",
        "/",
    })
    void routingAgreesWithTheCanonicalForm(String uri) {
        S3Handler.checkRequestTarget(uri);
        int q = uri.indexOf('?');
        String rawPath = q < 0 ? uri : uri.substring(0, q);
        String canonical = SigV4.canonicalUri(rawPath) + "?"
                + SigV4.canonicalQueryString(SigV4.rawQueryParams(uri));
        QueryStringDecoder wire = S3Handler.requestTarget(uri);
        QueryStringDecoder canon = S3Handler.requestTarget(canonical);
        assertThat(S3Handler.PathParts.parse(wire.rawPath()))
                .isEqualTo(S3Handler.PathParts.parse(canon.rawPath()));
        assertThat(sortedValues(wire.parameters())).isEqualTo(sortedValues(canon.parameters()));
    }

    private static Map<String, List<String>> sortedValues(Map<String, List<String>> params) {
        Map<String, List<String>> sorted = new TreeMap<>();
        params.forEach((name, values) -> sorted.put(name, values.stream().sorted().toList()));
        return sorted;
    }

    /** The signature over a header-signed canonical request written exactly as a client would. */
    private static String headerSignature(String method, String canonicalPath, String canonicalQuery) {
        String canonical = method + "\n" + canonicalPath + "\n" + canonicalQuery + "\n"
                + "host:" + HOST + "\n" + "x-amz-content-sha256:" + SigV4.UNSIGNED_PAYLOAD + "\n"
                + "x-amz-date:" + DATE + "\n\n"
                + "host;x-amz-content-sha256;x-amz-date\n" + SigV4.UNSIGNED_PAYLOAD;
        return sign(canonical);
    }

    private static String sign(String canonicalRequest) {
        String hash = SigV4.hex(SigV4.sha256(canonicalRequest.getBytes(StandardCharsets.UTF_8)));
        return SigV4.signature(SigV4.signingKey(KEY.secretKey(), CREDENTIAL),
                SigV4.stringToSign(DATE, CREDENTIAL.scope(), hash));
    }

    private static DefaultFullHttpRequest headerSigned(String method, String uri, String signature) {
        DefaultFullHttpRequest request = request(method, uri);
        request.headers().set("x-amz-date", DATE);
        request.headers().set("x-amz-content-sha256", SigV4.UNSIGNED_PAYLOAD);
        request.headers().set("Authorization", SigV4.ALGORITHM + " Credential="
                + KEY.accessKeyId() + "/" + CREDENTIAL.scope()
                + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + signature);
        return request;
    }

    private static DefaultFullHttpRequest request(String method, String uri) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1,
                HttpMethod.valueOf(method), uri, Unpooled.EMPTY_BUFFER);
        request.headers().set("Host", HOST);
        return request;
    }

    private Response exchange(DefaultFullHttpRequest request) {
        FakeCandyStore store = new FakeCandyStore();
        store.createBox("photos");
        Properties properties = new Properties();
        properties.setProperty("zookeeper.connect", "unused:2181");
        S3GatewayConfig config = S3GatewayConfig.fromProperties(properties, Map.of());
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store, config, authenticator,
                new S3AccessControl(true, store)));
        try {
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            try {
                return new Response(response.status().code(),
                        response.content().toString(StandardCharsets.UTF_8));
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private record Response(int status, String body) { }
}
