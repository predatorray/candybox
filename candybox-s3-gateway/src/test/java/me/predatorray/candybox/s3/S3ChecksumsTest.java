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

import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaders;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import me.predatorray.candybox.s3.S3Checksums.Algorithm;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class S3ChecksumsTest {

    private static final byte[] CHECK = "123456789".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] BODY = "hello checksum".getBytes(StandardCharsets.UTF_8);

    @Test
    void algorithmsMatchTheStandardCheckValues() {
        assertThat(hex(Algorithm.CRC32.digest(CHECK))).isEqualTo("cbf43926");
        assertThat(hex(Algorithm.CRC32C.digest(CHECK))).isEqualTo("e3069283");
        assertThat(hex(Algorithm.CRC64NVME.digest(CHECK))).isEqualTo("ae8b14860a799888");
        assertThat(hex(Algorithm.SHA1.digest(CHECK)))
                .isEqualTo("f7c3bc1d808e04732adf679965ccc34ca7ae3441");
        assertThat(hex(Algorithm.SHA256.digest(CHECK)))
                .isEqualTo("15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225");
        // The empty input: CRC-64/NVME of nothing is 0.
        assertThat(S3Checksums.Crc64Nvme.of(new byte[0])).isZero();
    }

    @Test
    void contentMd5MatchingPassesMismatchingIsBadDigestMalformedIsInvalidDigest() {
        S3Checksums.verifyContentMd5(headers(Map.of("Content-MD5", md5(BODY))), BODY);
        S3Checksums.verifyContentMd5(new DefaultHttpHeaders(), BODY);

        assertRejected(() -> S3Checksums.verifyContentMd5(
                headers(Map.of("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==")), BODY),
                S3ErrorCode.BAD_DIGEST);
        assertRejected(() -> S3Checksums.verifyContentMd5(
                headers(Map.of("Content-MD5", "not base64!")), BODY), S3ErrorCode.INVALID_DIGEST);
        assertRejected(() -> S3Checksums.verifyContentMd5(
                headers(Map.of("Content-MD5", "AAAA")), BODY), S3ErrorCode.INVALID_DIGEST);
    }

    @ParameterizedTest
    @EnumSource(Algorithm.class)
    void checksumHeaderIsVerifiedAndEchoed(Algorithm algorithm) {
        String value = algorithm.compute(BODY);
        S3Checksums.Echo echo = S3Checksums.verifyUploadHeaders(
                headers(Map.of(algorithm.headerName(), value)), BODY, Map.of());
        assertThat(echo).isEqualTo(new S3Checksums.Echo(algorithm, value));

        String wrong = algorithm.compute("tampered".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of(algorithm.headerName(), wrong)), BODY, Map.of()))
                .isInstanceOfSatisfying(S3Exception.class, e -> {
                    assertThat(e.error()).isEqualTo(S3ErrorCode.BAD_DIGEST);
                    assertThat(e.getMessage()).isEqualTo("The " + algorithm.name()
                            + " you specified did not match the calculated checksum.");
                });
        // Wrong length or not base64 at all.
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of(algorithm.headerName(), "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")),
                BODY, Map.of()), S3ErrorCode.INVALID_REQUEST);
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of(algorithm.headerName(), "%%%")), BODY, Map.of()), S3ErrorCode.INVALID_REQUEST);
        // Trailers use the same check.
        S3Checksums.verifyTrailers(Map.of(algorithm.headerName(), value), BODY);
        assertRejected(() -> S3Checksums.verifyTrailers(Map.of(algorithm.headerName(), wrong), BODY),
                S3ErrorCode.BAD_DIGEST);
    }

    @Test
    void multipleChecksumHeadersAreRejected() {
        assertRejected(() -> S3Checksums.verifyUploadHeaders(headers(Map.of(
                "x-amz-checksum-crc32", Algorithm.CRC32.compute(BODY),
                "x-amz-checksum-sha256", Algorithm.SHA256.compute(BODY))), BODY, Map.of()),
                S3ErrorCode.INVALID_REQUEST);
    }

    @Test
    void declaredAlgorithmMustComeWithItsVerifiedValue() {
        String crc = Algorithm.CRC32C.compute(BODY);
        // A verified trailer is echoed as sent; no checksum at all echoes nothing.
        assertThat(S3Checksums.verifyUploadHeaders(headers(Map.of(
                "x-amz-trailer", "x-amz-checksum-crc32c", "x-amz-sdk-checksum-algorithm", "CRC32C")),
                BODY, Map.of("x-amz-checksum-crc32c", crc)))
                .isEqualTo(new S3Checksums.Echo(Algorithm.CRC32C, crc));
        assertThat(S3Checksums.verifyUploadHeaders(new DefaultHttpHeaders(), BODY, Map.of())).isNull();
        // Unrelated x-amz-checksum-* headers (mode/type/algorithm) are not checksum values.
        assertThat(S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-checksum-mode", "ENABLED")), BODY, Map.of())).isNull();

        // An algorithm named without its value is rejected rather than computed and echoed.
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-sdk-checksum-algorithm", "CRC64NVME")), BODY, Map.of()),
                S3ErrorCode.INVALID_REQUEST);
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-trailer", "x-amz-checksum-crc32c")), BODY, Map.of()),
                S3ErrorCode.INVALID_REQUEST);
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-trailer", "x-amz-checksum-crc32c")), BODY,
                Map.of("x-amz-checksum-crc32", Algorithm.CRC32.compute(BODY))),
                S3ErrorCode.INVALID_REQUEST);
        // The declared algorithm must be the one sent.
        assertRejected(() -> S3Checksums.verifyUploadHeaders(headers(Map.of(
                "x-amz-sdk-checksum-algorithm", "SHA256",
                "x-amz-checksum-crc32", Algorithm.CRC32.compute(BODY))), BODY, Map.of()),
                S3ErrorCode.INVALID_REQUEST);
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-sdk-checksum-algorithm", "MD7")), BODY, Map.of()),
                S3ErrorCode.INVALID_REQUEST);
        // A header and a trailer together are two checksums.
        assertRejected(() -> S3Checksums.verifyUploadHeaders(
                headers(Map.of("x-amz-checksum-crc32c", crc)), BODY,
                Map.of("x-amz-checksum-sha1", Algorithm.SHA1.compute(BODY))),
                S3ErrorCode.INVALID_REQUEST);
    }

    private static void assertRejected(org.assertj.core.api.ThrowableAssert.ThrowingCallable call,
                                       S3ErrorCode code) {
        assertThatThrownBy(call).isInstanceOfSatisfying(S3Exception.class,
                e -> assertThat(e.error()).isEqualTo(code));
    }

    static HttpHeaders headers(Map<String, String> values) {
        HttpHeaders headers = new DefaultHttpHeaders();
        values.forEach(headers::set);
        return headers;
    }

    static String md5(byte[] data) {
        try {
            return java.util.Base64.getEncoder().encodeToString(
                    java.security.MessageDigest.getInstance("MD5").digest(data));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
