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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the SigV4 primitives against the worked example published in the AWS Signature
 * Version 4 documentation ({@code GET https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08}
 * with the well-known {@code AKIDEXAMPLE} credentials) — interoperability evidence that the
 * canonicalization, string-to-sign and key-derivation match AWS's, byte for byte.
 */
class SigV4Test {

    private static final String SECRET = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

    @Test
    void reproducesTheAwsDocumentationSignature() {
        Map<String, List<String>> query = new LinkedHashMap<>();
        query.put("Action", List.of("ListUsers"));
        query.put("Version", List.of("2010-05-08"));
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("content-type", "application/x-www-form-urlencoded; charset=utf-8");
        headers.put("host", "iam.amazonaws.com");
        headers.put("x-amz-date", "20150830T123600Z");
        List<String> signedHeaders = List.of("content-type", "host", "x-amz-date");
        String emptyPayloadHash = SigV4.hex(SigV4.sha256(new byte[0]));

        String canonicalHash = SigV4.canonicalRequestHash("GET", "/", query, headers,
                signedHeaders, emptyPayloadHash);
        assertThat(canonicalHash)
                .isEqualTo("f536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59");

        SigV4.Credential credential =
                SigV4.Credential.parse("AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request");
        String stringToSign = SigV4.stringToSign("20150830T123600Z", credential.scope(),
                canonicalHash);
        byte[] signingKey = SigV4.signingKey(SECRET, credential);
        assertThat(SigV4.signature(signingKey, stringToSign))
                .isEqualTo("5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7");
    }

    @Test
    void parsesTheAuthorizationHeader() {
        SigV4.AuthorizationHeader header = SigV4.AuthorizationHeader.parse(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/s3/aws4_request, "
                        + "SignedHeaders=host;x-amz-date, Signature=abc123");
        assertThat(header.credential().accessKeyId()).isEqualTo("AKIDEXAMPLE");
        assertThat(header.credential().region()).isEqualTo("us-east-1");
        assertThat(header.credential().service()).isEqualTo("s3");
        assertThat(header.signedHeaders()).containsExactly("host", "x-amz-date");
        assertThat(header.signature()).isEqualTo("abc123");
    }

    @Test
    void rawQueryParamsKeepEncodedOctetsAndFlagParams() {
        Map<String, List<String>> params =
                SigV4.rawQueryParams("/bucket/key?acl&prefix=a%2Fb&max-keys=2");
        assertThat(params.get("acl")).containsExactly("");
        assertThat(params.get("prefix")).containsExactly("a%2Fb"); // still encoded
        assertThat(params.get("max-keys")).containsExactly("2");
    }

    @Test
    void chunkSignaturesChain() {
        SigV4.Credential credential =
                SigV4.Credential.parse("AKIDEXAMPLE/20150830/us-east-1/s3/aws4_request");
        byte[] signingKey = SigV4.signingKey(SECRET, credential);
        String seed = "seedsignature";
        String first = SigV4.chunkSignature(signingKey, "20150830T123600Z", credential.scope(),
                seed, "hello".getBytes(StandardCharsets.UTF_8));
        String second = SigV4.chunkSignature(signingKey, "20150830T123600Z", credential.scope(),
                first, new byte[0]);
        // Deterministic and chained: re-deriving from the same inputs matches, and the second
        // chunk's signature depends on the first.
        assertThat(SigV4.chunkSignature(signingKey, "20150830T123600Z", credential.scope(), seed,
                "hello".getBytes(StandardCharsets.UTF_8))).isEqualTo(first);
        assertThat(second).isNotEqualTo(first);
    }

    // --- Canonical URI / query: UriEncode of the decoded values, whatever the wire encoding. ---
    // Expected strings follow the SigV4 spec (unreserved A-Z a-z 0-9 - . _ ~ literal, all else
    // uppercase %XX; '/' kept only as the path separator) and the AWS SigV4 test-suite cases.

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
        // get-vanilla / get-utf8 / get-space
        "/|/",
        "/%E1%88%B4|/%E1%88%B4",
        "/\u1234|/%E1%88%B4",
        "/example space/|/example%20space/",
        "/example%20space/|/example%20space/",
        // get-slash* family under S3's no-normalization rule: '//', '.' and '..' are kept.
        "//|//",
        "/example/..|/example/..",
        "/./example/.//|/./example/.//",
        // A reserved set a client canonicalizes to %XX but may send raw (OpenDAL/reqsign, curl).
        "/test/x%20!%40%23%24%25%5E%26()_%2B-%3D%3B'%2C.txt"
                + "|/test/x%20%21%40%23%24%25%5E%26%28%29_%2B-%3D%3B%27%2C.txt",
        "/b/k*@$,;=:|/b/k%2A%40%24%2C%3B%3D%3A",
        // '+' is a literal plus in a path; lowercase hex and over-encoded unreserved normalize.
        "/b/a+b|/b/a%2Bb",
        "/b/%7e%2d%2E%5f%41|/b/~-._A",
        "/b/a%2fb|/b/a%2Fb",
    })
    void canonicalUriEncodesTheDecodedPath(String rawPath, String expected) {
        assertThat(SigV4.canonicalUri(rawPath)).isEqualTo(expected);
    }

    @Test
    void canonicalQueryOfUnreservedCharactersIsUnchanged() {
        // get-vanilla-query-unreserved
        String unreserved = "-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        assertThat(canonicalQuery("/?" + unreserved + "=" + unreserved))
                .isEqualTo(unreserved + "=" + unreserved);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
        // get-vanilla-query-order-key-case / -order-value / get-vanilla-utf8-query
        "/?Param2=value2&Param1=value1|Param1=value1&Param2=value2",
        "/?Param1=value2&Param1=Value1|Param1=Value1&Param1=value2",
        "/?%E1%88%B4=bar|%E1%88%B4=bar",
        // OpenDAL's listing: a raw '/' in values is %2F canonically.
        "/test?list-type=2&prefix=a/b/&delimiter=/|delimiter=%2F&list-type=2&prefix=a%2Fb%2F",
        "/test?list-type=2&prefix=a%2Fb%2F&delimiter=%2F|delimiter=%2F&list-type=2&prefix=a%2Fb%2F",
        "/test?prefix=a%2fb|prefix=a%2Fb",
        // '+' in a query is a form-encoded space, canonically %20; a literal plus is %2B.
        "/b?prefix=a+b|prefix=a%20b",
        "/b?prefix=a%2Bb|prefix=a%2Bb",
        "/b?prefix=!'()*@$,;:=|prefix=%21%27%28%29%2A%40%24%2C%3B%3A%3D",
        // Flag params get an empty value; sorting is on the encoded name.
        "/b?uploads&acl|acl=&uploads=",
        "/b?b=1&%41=2|A=2&b=1",
    })
    void canonicalQueryEncodesTheDecodedNamesAndValues(String uri, String expected) {
        assertThat(canonicalQuery(uri)).isEqualTo(expected);
    }

    @Test
    void wireFormsOfTheSameRequestHaveTheSameCanonicalHash() {
        Map<String, String> headers = Map.of("host", "example.com");
        List<String> signed = List.of("host");
        String minimal = SigV4.canonicalRequestHash("GET", "/test/a!'()b",
                SigV4.rawQueryParams("/test/a!'()b?prefix=a/b/&delimiter=/"), headers, signed,
                SigV4.UNSIGNED_PAYLOAD);
        String encoded = SigV4.canonicalRequestHash("GET", "/test/a%21%27%28%29b",
                SigV4.rawQueryParams("/test/a%21%27%28%29b?prefix=a%2Fb%2F&delimiter=%2F"),
                headers, signed, SigV4.UNSIGNED_PAYLOAD);
        String clientCanonical = "GET\n/test/a%21%27%28%29b\ndelimiter=%2F&prefix=a%2Fb%2F\n"
                + "host:example.com\n\nhost\n" + SigV4.UNSIGNED_PAYLOAD;
        String clientHash = SigV4.hex(SigV4.sha256(clientCanonical.getBytes(StandardCharsets.UTF_8)));
        assertThat(minimal).isEqualTo(encoded).isEqualTo(clientHash);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/b/%G1", "/b/a%A", "/b/a%", "/b/%%41"})
    void malformedPathEscapesAreRejected(String rawPath) {
        assertThatIllegalArgumentException().isThrownBy(() -> SigV4.canonicalUri(rawPath))
                .withMessageContaining("Malformed percent-escape");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/b?prefix=%G1", "/b?prefix=a%A", "/b?pre%fix=a", "/b?x=%"})
    void malformedQueryEscapesAreRejected(String uri) {
        assertThatIllegalArgumentException().isThrownBy(() -> canonicalQuery(uri))
                .withMessageContaining("Malformed percent-escape");
    }

    private static String canonicalQuery(String uri) {
        return SigV4.canonicalQueryString(SigV4.rawQueryParams(uri));
    }
}
