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

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import java.io.IOException;
import java.io.InputStream;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

/**
 * The object bytes of a streamed PutObject / UploadPart body (#248), verified as they are read:
 * the {@code aws-chunked} framing is removed, the {@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD}
 * chunk signatures are checked chunk by chunk, and the MD5, a literal {@code x-amz-content-sha256}
 * and the declared {@code x-amz-checksum-*} digests are computed on the way. The checks that need
 * the whole body run when it ends, <em>before</em> {@link #read} reports end of stream; a failure is
 * thrown from {@code read} instead. Readers commit only after end of stream, so a body that fails
 * any check is never published. The checks and their S3 errors are the same as for an aggregated
 * body ({@link S3Authenticator#verifiedPayload}, {@link S3Checksums}).
 *
 * <p>Only the checksum algorithms the request declares (an {@code x-amz-checksum-*} header,
 * {@code x-amz-trailer} or {@code x-amz-sdk-checksum-algorithm}) are computed; a trailer of any
 * other algorithm is rejected as undeclared.
 */
final class S3UploadBody extends InputStream {

    private final InputStream raw;
    private final InputStream payload;
    private final AwsChunkedInputStream chunked;
    private final HttpHeaders headers;
    private final long maxBytes;
    private final S3Checksums.Hasher md5 = S3Checksums.messageDigestHasher("MD5");
    private final S3Checksums.Hasher sha256;
    private final String expectedSha256;
    private final Map<S3Checksums.Algorithm, S3Checksums.Hasher> checksums =
            new EnumMap<>(S3Checksums.Algorithm.class);
    private final Map<S3Checksums.Algorithm, byte[]> digests =
            new EnumMap<>(S3Checksums.Algorithm.class);
    private long length;
    private boolean verified;
    private byte[] md5Digest;
    private S3Checksums.Echo echo;

    S3UploadBody(InputStream raw, HttpHeaders headers, S3Authenticator.S3Auth auth,
                 long maxBytes) {
        this.raw = raw;
        this.headers = headers;
        this.maxBytes = maxBytes;
        String mode = auth.payloadSha256Header();
        String encoding = headers.get(HttpHeaderNames.CONTENT_ENCODING);
        boolean unverified = auth.isAnonymous() || mode == null
                || SigV4.UNSIGNED_PAYLOAD.equals(mode);
        boolean signedChunks = !unverified && SigV4.STREAMING_SIGNED.equals(mode);
        boolean framed = AwsChunked.isChunked(encoding, mode);
        if (framed) {
            chunked = new AwsChunkedInputStream(raw,
                    signedChunks ? new SignatureChain(auth) : null);
            payload = chunked;
        } else {
            chunked = null;
            payload = raw;
        }
        boolean literal = !unverified && !SigV4.STREAMING_SIGNED.equals(mode)
                && !SigV4.STREAMING_SIGNED_TRAILER.equals(mode)
                && !SigV4.STREAMING_UNSIGNED_TRAILER.equals(mode);
        expectedSha256 = literal ? mode.toLowerCase(Locale.ROOT) : null;
        sha256 = literal ? S3Checksums.messageDigestHasher("SHA-256") : null;
        for (S3Checksums.Algorithm a : S3Checksums.Algorithm.values()) {
            if (headers.contains(a.headerName())) {
                checksums.put(a, a.newHasher());
            }
        }
        S3Checksums.Algorithm trailer =
                S3Checksums.Algorithm.fromHeaderName(headers.get(S3Checksums.TRAILER));
        if (trailer != null) {
            checksums.putIfAbsent(trailer, trailer.newHasher());
        }
        S3Checksums.Algorithm sdk =
                S3Checksums.Algorithm.fromId(headers.get(S3Checksums.SDK_CHECKSUM_ALGORITHM));
        if (sdk != null) {
            checksums.putIfAbsent(sdk, sdk.newHasher());
        }
    }

    /** The verified body's MD5; valid once {@link #read} has returned end of stream. */
    byte[] md5() {
        requireVerified();
        return md5Digest;
    }

    /** The verified checksum to echo (null when none); valid once the body ended. */
    S3Checksums.Echo echo() {
        requireVerified();
        return echo;
    }

    /** Object bytes read so far. */
    long length() {
        return length;
    }

    private void requireVerified() {
        if (!verified) {
            throw new IllegalStateException("The upload body has not been read to its end");
        }
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        if (verified) {
            return -1;
        }
        int n = payload.read(b, off, len);
        if (n < 0) {
            finish();
            return -1;
        }
        length += n;
        if (length > maxBytes) {
            throw new S3Exception(S3ErrorCode.ENTITY_TOO_LARGE, "Request body exceeds the maximum of "
                    + maxBytes + " bytes for a single PUT or part");
        }
        md5.update(b, off, n);
        if (sha256 != null) {
            sha256.update(b, off, n);
        }
        for (S3Checksums.Hasher h : checksums.values()) {
            h.update(b, off, n);
        }
        return n;
    }

    /** The whole-body checks, in the order the aggregated path runs them. */
    private void finish() throws IOException {
        if (chunked != null) {
            // Anything after the final chunk is ignored, as decode() ignores it; drain it so the
            // connection can carry the next request.
            byte[] skip = new byte[8192];
            while (raw.read(skip) >= 0) {
                // discard
            }
        }
        for (Map.Entry<S3Checksums.Algorithm, S3Checksums.Hasher> e : checksums.entrySet()) {
            digests.put(e.getKey(), e.getValue().digest());
        }
        Map<String, String> trailers = chunked == null ? Map.of() : chunked.trailers();
        if (chunked != null) {
            S3Checksums.verifyTrailers(trailers, this::digestOf);
        }
        if (sha256 != null && !SigV4.signatureEquals(SigV4.hex(sha256.digest()), expectedSha256)) {
            throw new S3Exception(S3ErrorCode.X_AMZ_CONTENT_SHA256_MISMATCH,
                    "The provided 'x-amz-content-sha256' header does not match what was computed.");
        }
        byte[] digest = md5.digest();
        S3Checksums.verifyContentMd5(headers, () -> digest);
        echo = S3Checksums.verifyUploadHeaders(headers, this::digestOf, trailers);
        md5Digest = digest;
        verified = true;
    }

    private byte[] digestOf(S3Checksums.Algorithm algorithm) {
        byte[] digest = digests.get(algorithm);
        if (digest == null) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "The " + algorithm.headerName()
                    + " trailer was not declared in " + S3Checksums.TRAILER + ".");
        }
        return digest;
    }

    /** Checks the {@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD} chain, seeded by the request's signature. */
    private static final class SignatureChain implements AwsChunkedInputStream.ChunkVerifier {
        private final S3Authenticator.S3Auth auth;
        private String previous;

        SignatureChain(S3Authenticator.S3Auth auth) {
            this.auth = auth;
            this.previous = auth.seedSignature();
        }

        @Override
        public void chunkEnded(String signature, byte[] sha256) {
            if (signature == null) {
                throw new S3Exception(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH,
                        "Missing chunk-signature in a signed streaming payload");
            }
            String expected = SigV4.chunkSignatureOfHash(auth.signingKey(), auth.amzDate(),
                    auth.scope(), previous, sha256);
            if (!SigV4.signatureEquals(expected, signature)) {
                throw new S3Exception(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH,
                        "Chunk signature mismatch in streaming payload");
            }
            previous = signature;
        }
    }
}
