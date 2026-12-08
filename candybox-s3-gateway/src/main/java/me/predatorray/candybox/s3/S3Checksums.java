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

import io.netty.handler.codec.http.HttpHeaders;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;

/**
 * S3 request-integrity checks for uploaded bodies: {@code Content-MD5} and the flexible
 * {@code x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}} checksums, sent either as a request
 * header or as an {@code aws-chunked} trailer. Every check runs over the decoded object bytes
 * before anything is written, so a mismatching body is rejected and never stored.
 *
 * <p>Error mapping follows S3: a malformed {@code Content-MD5} is {@code InvalidDigest}, a
 * mismatching one is {@code BadDigest}; a malformed checksum value is {@code InvalidRequest} and a
 * mismatching one is {@code BadDigest}.
 */
final class S3Checksums {

    static final String CHECKSUM_HEADER_PREFIX = "x-amz-checksum-";
    static final String SDK_CHECKSUM_ALGORITHM = "x-amz-sdk-checksum-algorithm";
    static final String TRAILER = "x-amz-trailer";
    static final String CONTENT_MD5 = "content-md5";

    /** The S3 flexible-checksum algorithms. */
    enum Algorithm {
        CRC32("crc32", 4),
        CRC32C("crc32c", 4),
        CRC64NVME("crc64nvme", 8),
        SHA1("sha1", 20),
        SHA256("sha256", 32);

        private final String id;
        private final int digestBytes;

        Algorithm(String id, int digestBytes) {
            this.id = id;
            this.digestBytes = digestBytes;
        }

        /** The request/response header (and trailer) name, e.g. {@code x-amz-checksum-crc32c}. */
        String headerName() {
            return CHECKSUM_HEADER_PREFIX + id;
        }

        /** The raw digest of {@code data}. */
        byte[] digest(byte[] data) {
            Hasher hasher = newHasher();
            hasher.update(data, 0, data.length);
            return hasher.digest();
        }

        /** An incremental digest, for bodies that are verified while they stream. */
        Hasher newHasher() {
            return switch (this) {
                case CRC32 -> {
                    CRC32 crc = new CRC32();
                    yield hasher(crc::update, () -> intBytes((int) crc.getValue()));
                }
                case CRC32C -> {
                    CRC32C crc = new CRC32C();
                    yield hasher(crc::update, () -> intBytes((int) crc.getValue()));
                }
                case CRC64NVME -> {
                    Crc64Nvme crc = new Crc64Nvme();
                    yield hasher(crc::update, () -> longBytes(crc.value()));
                }
                case SHA1 -> messageDigestHasher("SHA-1");
                case SHA256 -> messageDigestHasher("SHA-256");
            };
        }

        /** The base64 checksum of {@code data}, as S3 sends it on the wire. */
        String compute(byte[] data) {
            return Base64.getEncoder().encodeToString(digest(data));
        }

        /** Matches an algorithm id case-insensitively ({@code CRC32C}, {@code crc32c}); else null. */
        static Algorithm fromId(String id) {
            if (id == null) {
                return null;
            }
            String normalized = id.trim().toLowerCase(Locale.ROOT);
            for (Algorithm a : values()) {
                if (a.id.equals(normalized)) {
                    return a;
                }
            }
            return null;
        }

        /** Matches a full {@code x-amz-checksum-<alg>} header name; else null. */
        static Algorithm fromHeaderName(String name) {
            if (name == null) {
                return null;
            }
            String lower = name.trim().toLowerCase(Locale.ROOT);
            return lower.startsWith(CHECKSUM_HEADER_PREFIX)
                    ? fromId(lower.substring(CHECKSUM_HEADER_PREFIX.length())) : null;
        }
    }

    /** An incremental digest of a body. */
    interface Hasher {
        void update(byte[] data, int off, int len);

        byte[] digest();
    }

    private interface Updater {
        void update(byte[] data, int off, int len);
    }

    private static Hasher hasher(Updater updater, java.util.function.Supplier<byte[]> digest) {
        return new Hasher() {
            @Override
            public void update(byte[] data, int off, int len) {
                updater.update(data, off, len);
            }

            @Override
            public byte[] digest() {
                return digest.get();
            }
        };
    }

    static Hasher messageDigestHasher(String algorithm) {
        MessageDigest md;
        try {
            md = MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " is a mandatory JDK algorithm", e);
        }
        return hasher(md::update, md::digest);
    }

    /** A verified (or server-computed) checksum to echo back in the response. */
    record Echo(Algorithm algorithm, String value) {
    }

    private S3Checksums() {
    }

    /**
     * Verifies a {@code Content-MD5} header against {@code body}, if present. Applies to every
     * request body S3 accepts it on (objects, parts, DeleteObjects, ACL documents, ...).
     */
    static void verifyContentMd5(HttpHeaders headers, byte[] body) {
        verifyContentMd5Digest(headers, body);
    }

    /**
     * {@link #verifyContentMd5}, returning the MD5 of {@code body} it computed, or {@code null} when
     * there was no {@code Content-MD5} to verify, so a caller that also needs the digest (the
     * PutObject ETag) does not hash the body twice.
     */
    static byte[] verifyContentMd5Digest(HttpHeaders headers, byte[] body) {
        String header = headers.get(CONTENT_MD5);
        if (header == null) {
            return null;
        }
        byte[] expected = decodeBase64(header);
        if (expected == null || expected.length != 16) {
            throw new S3Exception(S3ErrorCode.INVALID_DIGEST,
                    "The Content-MD5 you specified was invalid.");
        }
        byte[] actual = messageDigest("MD5", body);
        verifyContentMd5(expected, actual);
        return actual;
    }

    /**
     * {@link #verifyContentMd5Digest} against an already computed MD5 {@code actual} of a streamed
     * body; does nothing when there is no {@code Content-MD5}.
     */
    static void verifyContentMd5(HttpHeaders headers, java.util.function.Supplier<byte[]> actual) {
        String header = headers.get(CONTENT_MD5);
        if (header == null) {
            return;
        }
        byte[] expected = decodeBase64(header);
        if (expected == null || expected.length != 16) {
            throw new S3Exception(S3ErrorCode.INVALID_DIGEST,
                    "The Content-MD5 you specified was invalid.");
        }
        verifyContentMd5(expected, actual.get());
    }

    private static void verifyContentMd5(byte[] expected, byte[] actual) {
        if (!MessageDigest.isEqual(expected, actual)) {
            throw new S3Exception(S3ErrorCode.BAD_DIGEST,
                    "The Content-MD5 you specified did not match what we received.");
        }
    }

    /**
     * Verifies the checksum of an object or part upload and returns the value to echo, or null
     * when the request carries no checksum. The value comes from one {@code x-amz-checksum-<alg>}
     * header (verified here against the decoded {@code body}) or one recognized trailer in
     * {@code trailers} (already verified by {@link #verifyTrailers} while unframing). Only a value
     * that was actually compared is echoed. As on S3, the request is {@code InvalidRequest} when it
     * carries more than one checksum, when {@code x-amz-sdk-checksum-algorithm} names another
     * algorithm than the one sent, or when {@code x-amz-sdk-checksum-algorithm} or
     * {@code x-amz-trailer} declares an algorithm whose value is missing.
     */
    static Echo verifyUploadHeaders(HttpHeaders headers, byte[] body, Map<String, String> trailers) {
        return verifyUploadHeaders(headers, a -> a.digest(body), trailers);
    }

    /**
     * {@link #verifyUploadHeaders(HttpHeaders, byte[], Map)} with the body's digests supplied by
     * {@code digestOf} (for a streamed body, whose digests were computed as it went by).
     */
    static Echo verifyUploadHeaders(HttpHeaders headers,
                                    java.util.function.Function<Algorithm, byte[]> digestOf,
                                    Map<String, String> trailers) {
        List<Echo> supplied = new ArrayList<>(1);
        for (Algorithm a : Algorithm.values()) {
            String value = headers.get(a.headerName());
            if (value != null) {
                supplied.add(new Echo(a, value.trim()));
            }
        }
        for (Map.Entry<String, String> trailer : trailers.entrySet()) {
            Algorithm a = Algorithm.fromHeaderName(trailer.getKey());
            if (a != null && trailer.getValue() != null) {
                supplied.add(new Echo(a, trailer.getValue().trim()));
            }
        }
        if (supplied.size() > 1) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Expecting a single x-amz-checksum- "
                    + "header. Multiple checksum Types are not allowed.");
        }
        Echo echo = supplied.isEmpty() ? null : supplied.get(0);
        if (echo != null && headers.contains(echo.algorithm().headerName())) {
            verify(echo.algorithm(), echo.value(), digestOf, "header");
        }

        String declaredTrailer = headers.get(TRAILER);
        if (declaredTrailer != null && !declaredTrailer.isBlank()) {
            Algorithm trailerAlgorithm = Algorithm.fromHeaderName(declaredTrailer);
            if (trailerAlgorithm != null
                    && (echo == null || echo.algorithm() != trailerAlgorithm)) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST, TRAILER + " " + declaredTrailer
                        + " was declared, but no corresponding trailer was found.");
            }
        }
        String sdkAlgorithm = headers.get(SDK_CHECKSUM_ALGORITHM);
        if (sdkAlgorithm != null && !sdkAlgorithm.isBlank()) {
            Algorithm declared = Algorithm.fromId(sdkAlgorithm);
            if (declared == null) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                        "Value for " + SDK_CHECKSUM_ALGORITHM + " header is invalid.");
            }
            if (echo == null) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST, SDK_CHECKSUM_ALGORITHM
                        + " specified, but no corresponding x-amz-checksum-* or x-amz-trailer"
                        + " headers were found.");
            }
            if (echo.algorithm() != declared) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Value for "
                        + SDK_CHECKSUM_ALGORITHM + " header is invalid: it names " + declared.name()
                        + " but the request carries " + echo.algorithm().headerName() + ".");
            }
        }
        return echo;
    }

    /**
     * Verifies every recognized {@code x-amz-checksum-<alg>} trailer of an {@code aws-chunked}
     * body against the unframed {@code payload}.
     */
    static void verifyTrailers(Map<String, String> trailers, byte[] payload) {
        verifyTrailers(trailers, a -> a.digest(payload));
    }

    /** {@link #verifyTrailers(Map, byte[])} with the payload's digests supplied by {@code digestOf}. */
    static void verifyTrailers(Map<String, String> trailers,
                               java.util.function.Function<Algorithm, byte[]> digestOf) {
        for (Map.Entry<String, String> trailer : trailers.entrySet()) {
            Algorithm algorithm = Algorithm.fromHeaderName(trailer.getKey());
            if (algorithm != null) {
                verify(algorithm, trailer.getValue(), digestOf, "trailer");
            }
        }
    }

    /** Decodes a base64 checksum value of {@code algorithm}; null when malformed. */
    static byte[] decodeChecksum(Algorithm algorithm, String value) {
        byte[] decoded = decodeBase64(value);
        return decoded == null || decoded.length != algorithm.digestBytes ? null : decoded;
    }

    private static void verify(Algorithm algorithm, String value,
                               java.util.function.Function<Algorithm, byte[]> digestOf,
                               String where) {
        byte[] expected = decodeChecksum(algorithm, value);
        if (expected == null) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Value for " + algorithm.headerName() + " " + where + " is invalid.");
        }
        if (!MessageDigest.isEqual(expected, digestOf.apply(algorithm))) {
            throw new S3Exception(S3ErrorCode.BAD_DIGEST, "The " + algorithm.name()
                    + " you specified did not match the calculated checksum.");
        }
    }

    private static byte[] decodeBase64(String value) {
        if (value == null) {
            return null;
        }
        try {
            return Base64.getDecoder().decode(value.trim());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static byte[] messageDigest(String algorithm, byte[] data) {
        try {
            return MessageDigest.getInstance(algorithm).digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " is a mandatory JDK algorithm", e);
        }
    }

    private static byte[] intBytes(int v) {
        return new byte[]{(byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v};
    }

    private static byte[] longBytes(long v) {
        byte[] out = new byte[8];
        for (int i = 7; i >= 0; i--) {
            out[i] = (byte) v;
            v >>>= 8;
        }
        return out;
    }

    /**
     * CRC-64/NVME (the AWS SDK default checksum since 2025): reflected polynomial
     * {@code 0x9a6c9329ac4bc9b5}, init and final XOR all ones. Check value for
     * {@code "123456789"} is {@code 0xae8b14860a799888}.
     */
    static final class Crc64Nvme {
        private static final long[] TABLE = new long[256];

        static {
            for (int i = 0; i < 256; i++) {
                long crc = i;
                for (int bit = 0; bit < 8; bit++) {
                    crc = (crc & 1) != 0 ? (crc >>> 1) ^ 0x9a6c9329ac4bc9b5L : crc >>> 1;
                }
                TABLE[i] = crc;
            }
        }

        private long crc = -1L;

        Crc64Nvme() {
        }

        void update(byte[] data, int off, int len) {
            long c = crc;
            for (int i = off; i < off + len; i++) {
                c = TABLE[(int) ((c ^ data[i]) & 0xff)] ^ (c >>> 8);
            }
            crc = c;
        }

        long value() {
            return ~crc;
        }

        static long of(byte[] data) {
            Crc64Nvme crc = new Crc64Nvme();
            crc.update(data, 0, data.length);
            return crc.value();
        }
    }
}
