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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The streaming form of {@link AwsChunked#decode}: unframes an {@code aws-chunked} body as it is
 * read, holding at most one header or trailer line, so a streamed upload (#248) never buffers the
 * whole body. It accepts exactly what {@link AwsChunked#decode} accepts: a body that ends where a
 * chunk header is expected ends the payload, the CRLF after chunk data is optional, and a final
 * unterminated trailer line is read. Each chunk's SHA-256 goes to the {@link ChunkVerifier} when
 * the chunk ends, so a signature chain is checked chunk by chunk.
 */
final class AwsChunkedInputStream extends InputStream {

    /** Longest chunk header or trailer line accepted (a signature extension is ~100 bytes). */
    static final int MAX_LINE_BYTES = 8 << 10;
    /** Most trailer lines accepted after the final chunk. */
    static final int MAX_TRAILERS = 64;

    /** Told each chunk's signature (null when unsigned) and SHA-256 when the chunk ends. */
    interface ChunkVerifier {
        void chunkEnded(String signature, byte[] sha256);
    }

    private final PushbackInputStream in;
    private final ChunkVerifier verifier;
    private final Map<String, String> trailers = new LinkedHashMap<>();
    private long remaining;
    private String signature;
    private S3Checksums.Hasher chunkHash;
    private boolean done;

    /** @param verifier told about every chunk, or null to skip hashing chunks */
    AwsChunkedInputStream(InputStream framed, ChunkVerifier verifier) {
        this.in = new PushbackInputStream(framed, 2);
        this.verifier = verifier;
    }

    /** The trailers after the final chunk (lower-cased names); complete once EOF was read. */
    Map<String, String> trailers() {
        return trailers;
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
        while (remaining == 0) {
            if (done || !nextChunk()) {
                return -1;
            }
        }
        int n = in.read(b, off, (int) Math.min(len, remaining));
        if (n < 0) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Truncated aws-chunked chunk");
        }
        if (chunkHash != null) {
            chunkHash.update(b, off, n);
        }
        remaining -= n;
        if (remaining == 0) {
            endChunk();
        }
        return n;
    }

    /** Reads the next chunk header; false when the payload has ended. */
    private boolean nextChunk() throws IOException {
        String header = readLine(false);
        if (header == null) {
            done = true; // no further chunk header: the payload ends here
            return false;
        }
        int semi = header.indexOf(';');
        String sizeHex = (semi >= 0 ? header.substring(0, semi) : header).trim();
        signature = null;
        if (semi >= 0) {
            String ext = header.substring(semi + 1).trim();
            if (ext.startsWith("chunk-signature=")) {
                signature = ext.substring("chunk-signature=".length()).trim();
            }
        }
        int size;
        try {
            size = Integer.parseInt(sizeHex, 16);
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Malformed aws-chunked size: " + sizeHex);
        }
        if (size < 0) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Malformed aws-chunked size: " + sizeHex);
        }
        chunkHash = verifier == null ? null : S3Checksums.messageDigestHasher("SHA-256");
        if (size == 0) {
            if (verifier != null) {
                verifier.chunkEnded(signature, chunkHash.digest());
            }
            readTrailers();
            done = true;
            return false;
        }
        remaining = size;
        return true;
    }

    private void endChunk() throws IOException {
        // Each chunk's data is followed by a CRLF (tolerated when missing, as in decode()).
        int cr = in.read();
        if (cr == '\r') {
            int lf = in.read();
            if (lf != '\n') {
                if (lf >= 0) {
                    in.unread(lf);
                }
                in.unread(cr);
            }
        } else if (cr >= 0) {
            in.unread(cr);
        }
        if (verifier != null) {
            verifier.chunkEnded(signature, chunkHash.digest());
        }
    }

    private void readTrailers() throws IOException {
        String line;
        int lines = 0;
        while ((line = readLine(true)) != null && !line.isEmpty()) {
            if (++lines > MAX_TRAILERS) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                        "Malformed aws-chunked body: too many trailers");
            }
            int colon = line.indexOf(':');
            if (colon > 0) {
                trailers.put(line.substring(0, colon).trim().toLowerCase(Locale.ROOT),
                        line.substring(colon + 1).trim());
            }
        }
    }

    /**
     * Reads one CRLF-terminated line. At EOF: null if nothing was read; otherwise the partial line
     * when {@code tolerateUnterminated} (a final trailer), else a malformed-header error.
     */
    private String readLine(boolean tolerateUnterminated) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream(64);
        while (true) {
            int c = in.read();
            if (c < 0) {
                if (line.size() == 0) {
                    return null;
                }
                if (tolerateUnterminated) {
                    return line.toString(StandardCharsets.US_ASCII);
                }
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                        "Malformed aws-chunked body: no chunk header");
            }
            if (c == '\r') {
                int lf = in.read();
                if (lf == '\n') {
                    return line.toString(StandardCharsets.US_ASCII);
                }
                if (lf >= 0) {
                    in.unread(lf);
                }
            }
            line.write(c);
            if (line.size() > MAX_LINE_BYTES) {
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                        "Malformed aws-chunked body: header line too long");
            }
        }
    }
}
