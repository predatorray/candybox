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
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.s3.S3Checksums.Algorithm;
import org.junit.jupiter.api.Test;

/**
 * A streamed upload body ({@link S3UploadBody}, #248) accepts and rejects exactly what the
 * aggregated path does ({@link S3Authenticator#verifiedPayload} plus the upload checks), with the
 * same S3 error, the same object bytes, MD5 and echoed checksum, however the body is sliced.
 */
class S3UploadBodyTest {

    private static final String DATE = "20260101T000000Z";
    private static final String SCOPE = "20260101/us-east-1/s3/aws4_request";
    private static final byte[] KEY = "signing-key-for-tests".getBytes(StandardCharsets.UTF_8);
    private static final String SEED = "seed".repeat(16);

    private final S3Authenticator authenticator = new S3Authenticator(false, true,
            id -> java.util.Optional.empty(), "us-east-1", new ManualClock(0));

    private static S3Authenticator.S3Auth anonymous() {
        return S3Authenticator.S3Auth.anonymous();
    }

    private static S3Authenticator.S3Auth signed(String mode) {
        return new S3Authenticator.S3Auth(Principal.user("u"), mode, KEY, SEED, DATE, SCOPE);
    }

    private static byte[] random(int n) {
        byte[] b = new byte[n];
        new Random(n).nextBytes(b);
        return b;
    }

    private static byte[] md5Of(byte[] data) {
        S3Checksums.Hasher h = S3Checksums.messageDigestHasher("MD5");
        h.update(data, 0, data.length);
        return h.digest();
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    /** Frames {@code payload} as aws-chunked with chunks of {@code chunk} bytes. */
    private static byte[] framed(byte[] payload, int chunk, boolean sign, String trailers) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String previous = SEED;
        List<byte[]> chunks = new ArrayList<>();
        for (int pos = 0; pos < payload.length; pos += chunk) {
            chunks.add(Arrays.copyOfRange(payload, pos, Math.min(payload.length, pos + chunk)));
        }
        chunks.add(new byte[0]);
        for (byte[] data : chunks) {
            String header = Integer.toHexString(data.length);
            if (sign) {
                previous = SigV4.chunkSignature(KEY, DATE, SCOPE, previous, data);
                header += ";chunk-signature=" + previous;
            }
            out.writeBytes(ascii(header + "\r\n"));
            out.writeBytes(data);
            out.writeBytes(ascii(data.length > 0 ? "\r\n" : trailers + "\r\n"));
        }
        return out.toByteArray();
    }

    private record Outcome(String error, byte[] payload, String md5, S3Checksums.Echo echo) {
        @Override
        public boolean equals(Object o) {
            return o instanceof Outcome other && java.util.Objects.equals(error, other.error)
                    && Arrays.equals(payload, other.payload) && java.util.Objects.equals(md5, other.md5)
                    && java.util.Objects.equals(echo, other.echo);
        }

        @Override
        public int hashCode() {
            return 0;
        }

        @Override
        public String toString() {
            return error != null ? "error " + error
                    : "ok " + payload.length + " bytes md5=" + md5 + " echo=" + echo;
        }
    }

    private Outcome aggregated(S3Authenticator.S3Auth auth, HttpHeaders headers, byte[] raw) {
        try {
            S3Authenticator.VerifiedPayload body = authenticator.verifiedPayload(auth, raw,
                    headers.get("Content-Encoding"));
            byte[] md5 = S3Checksums.verifyContentMd5Digest(headers, body.payload());
            S3Checksums.Echo echo = S3Checksums.verifyUploadHeaders(headers, body.payload(),
                    body.trailers());
            String hex = SigV4.hex(md5 != null ? md5 : md5Of(body.payload()));
            return new Outcome(null, body.payload(), hex, echo);
        } catch (S3Exception e) {
            return new Outcome(e.error().code(), null, null, null);
        }
    }

    /** Reads the streamed body through an input that returns at most {@code slice} bytes a call. */
    private static Outcome streamed(S3Authenticator.S3Auth auth, HttpHeaders headers, byte[] raw,
                                    int slice) {
        InputStream trickle = new InputStream() {
            private int pos;

            @Override
            public int read() {
                return pos < raw.length ? raw[pos++] & 0xff : -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (pos >= raw.length) {
                    return -1;
                }
                int n = Math.min(Math.min(len, slice), raw.length - pos);
                System.arraycopy(raw, pos, b, off, n);
                pos += n;
                return n;
            }
        };
        try {
            S3UploadBody body = new S3UploadBody(trickle, headers, auth, Long.MAX_VALUE);
            byte[] payload = body.readAllBytes();
            return new Outcome(null, payload, SigV4.hex(body.md5()), body.echo());
        } catch (S3Exception e) {
            return new Outcome(e.error().code(), null, null, null);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private record Case(String name, S3Authenticator.S3Auth auth, HttpHeaders headers, byte[] raw) {
    }

    private static HttpHeaders headers(String... nameValues) {
        HttpHeaders h = new DefaultHttpHeaders();
        for (int i = 0; i < nameValues.length; i += 2) {
            h.set(nameValues[i], nameValues[i + 1]);
        }
        return h;
    }

    private List<Case> cases() {
        byte[] data = random(10_000);
        byte[] other = random(9_999);
        String md5 = S3ChecksumsTest.md5(data);
        List<Case> cases = new ArrayList<>();
        cases.add(new Case("plain", anonymous(), headers(), data));
        cases.add(new Case("empty", anonymous(), headers(), new byte[0]));
        cases.add(new Case("md5 ok", anonymous(), headers("Content-MD5", md5), data));
        cases.add(new Case("md5 bad", anonymous(), headers("Content-MD5", md5), other));
        cases.add(new Case("md5 malformed", anonymous(), headers("Content-MD5", "bogus"), data));
        for (Algorithm a : Algorithm.values()) {
            cases.add(new Case(a + " ok", anonymous(), headers(a.headerName(), a.compute(data),
                    "x-amz-sdk-checksum-algorithm", a.name()), data));
            cases.add(new Case(a + " bad", anonymous(), headers(a.headerName(), a.compute(data)),
                    other));
            cases.add(new Case(a + " malformed", anonymous(), headers(a.headerName(), "AAAA"),
                    data));
        }
        cases.add(new Case("two checksums", anonymous(), headers(
                "x-amz-checksum-crc32", Algorithm.CRC32.compute(data),
                "x-amz-checksum-crc32c", Algorithm.CRC32C.compute(data)), data));
        cases.add(new Case("sdk mismatch", anonymous(), headers(
                "x-amz-checksum-crc32", Algorithm.CRC32.compute(data),
                "x-amz-sdk-checksum-algorithm", "SHA256"), data));
        cases.add(new Case("sdk without checksum", anonymous(), headers(
                "x-amz-sdk-checksum-algorithm", "CRC32"), data));
        String sha = SigV4.hex(SigV4.sha256(data));
        cases.add(new Case("sha256 ok", signed(sha), headers("x-amz-content-sha256", sha), data));
        cases.add(new Case("sha256 bad", signed(sha), headers("x-amz-content-sha256", sha), other));
        cases.add(new Case("unsigned payload", signed(SigV4.UNSIGNED_PAYLOAD), headers(), other));
        for (int chunk : new int[]{1, 777, 4096, 20_000}) {
            String crc = Algorithm.CRC64NVME.compute(data);
            HttpHeaders trailer = headers("Content-Encoding", "aws-chunked",
                    "x-amz-trailer", "x-amz-checksum-crc64nvme");
            cases.add(new Case("trailer ok " + chunk, signed(SigV4.STREAMING_UNSIGNED_TRAILER),
                    trailer, framed(data, chunk, false, "x-amz-checksum-crc64nvme:" + crc + "\r\n")));
            cases.add(new Case("trailer bad " + chunk, signed(SigV4.STREAMING_UNSIGNED_TRAILER),
                    trailer, framed(other, chunk, false, "x-amz-checksum-crc64nvme:" + crc + "\r\n")));
            cases.add(new Case("trailer missing " + chunk, signed(SigV4.STREAMING_UNSIGNED_TRAILER),
                    trailer, framed(data, chunk, false, "")));
            cases.add(new Case("anonymous chunked " + chunk, anonymous(),
                    headers("Content-Encoding", "aws-chunked"), framed(data, chunk, false, "")));
            cases.add(new Case("signed chunks ok " + chunk, signed(SigV4.STREAMING_SIGNED),
                    headers("Content-Encoding", "aws-chunked"), framed(data, chunk, true, "")));
            byte[] tampered = framed(data, chunk, true, "");
            tampered[tampered.length / 2] ^= 1;
            cases.add(new Case("signed chunks tampered " + chunk, signed(SigV4.STREAMING_SIGNED),
                    headers("Content-Encoding", "aws-chunked"), tampered));
            cases.add(new Case("signed chunks missing signature " + chunk,
                    signed(SigV4.STREAMING_SIGNED), headers("Content-Encoding", "aws-chunked"),
                    framed(data, chunk, false, "")));
        }
        cases.add(new Case("no final chunk", anonymous(), headers("Content-Encoding", "aws-chunked"),
                ascii("3\r\nabc\r\n")));
        cases.add(new Case("no CRLF after data", anonymous(),
                headers("Content-Encoding", "aws-chunked"), ascii("3\r\nabc2\r\nde0\r\n\r\n")));
        cases.add(new Case("truncated chunk", anonymous(), headers("Content-Encoding", "aws-chunked"),
                ascii("9\r\nabc")));
        cases.add(new Case("bad size", anonymous(), headers("Content-Encoding", "aws-chunked"),
                ascii("zz\r\nabc\r\n0\r\n\r\n")));
        cases.add(new Case("no header CRLF", anonymous(), headers("Content-Encoding", "aws-chunked"),
                ascii("3\r\nabc\r\n0")));
        cases.add(new Case("unterminated trailer", signed(SigV4.STREAMING_UNSIGNED_TRAILER),
                headers("Content-Encoding", "aws-chunked", "x-amz-trailer", "x-amz-checksum-crc32"),
                ascii("3\r\nabc\r\n0\r\nx-amz-checksum-crc32:" + Algorithm.CRC32.compute(ascii("abc")))));
        return cases;
    }

    @Test
    void streamedBodyMatchesTheAggregatedChecksForEverySlicing() {
        for (Case c : cases()) {
            Outcome expected = aggregated(c.auth(), c.headers(), c.raw());
            for (int slice : new int[]{1, 3, 1000, Integer.MAX_VALUE}) {
                assertThat(streamed(c.auth(), c.headers(), c.raw(), slice))
                        .as(c.name() + " sliced by " + slice).isEqualTo(expected);
            }
        }
    }

    @Test
    void casesCoverBothOutcomes() {
        long errors = cases().stream()
                .filter(c -> aggregated(c.auth(), c.headers(), c.raw()).error() != null).count();
        assertThat(errors).isBetween(10L, (long) cases().size() - 10);
    }

    @Test
    void anUndeclaredTrailerAlgorithmIsRefused() {
        byte[] body = ascii("3\r\nabc\r\n0\r\nx-amz-checksum-sha1:"
                + Algorithm.SHA1.compute(ascii("abc")) + "\r\n\r\n");
        assertThatThrownBy(() -> new S3UploadBody(new java.io.ByteArrayInputStream(body),
                headers("Content-Encoding", "aws-chunked"), anonymous(), Long.MAX_VALUE)
                .readAllBytes())
                .isInstanceOf(S3Exception.class).hasMessageContaining("not declared");
    }

    @Test
    void aBodyOverTheLimitIsEntityTooLarge() {
        assertThatThrownBy(() -> new S3UploadBody(new java.io.ByteArrayInputStream(new byte[11]),
                headers(), anonymous(), 10).readAllBytes())
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.ENTITY_TOO_LARGE));
    }

    @Test
    void digestsAreOnlyAvailableAfterTheEnd() {
        S3UploadBody body = new S3UploadBody(new java.io.ByteArrayInputStream(new byte[3]),
                headers(), anonymous(), 10);
        assertThatThrownBy(body::md5).isInstanceOf(IllegalStateException.class);
    }
}
