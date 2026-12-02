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

import me.predatorray.candybox.client.CandyboxClient.CandyInfo;
import me.predatorray.candybox.client.CandyboxClient.Listing;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.CandyPrecondition;

/**
 * Renders the S3 {@code ETag} of an object or part.
 *
 * <p><b>Stored MD5 ETags.</b> A node stores an MD5-based ETag with every object it writes (the
 * {@link ObjectEtag} in its locator): {@code "<md5>"} for a single PUT, and the AWS
 * {@code "<md5 of the part md5s>-N"} for a multipart upload (including {@code -1}). UploadPart
 * returns the part's MD5. Every API that describes an object uses the stored value.
 *
 * <p><b>Legacy CRC32C form.</b> An object or in-flight part written before ETags were stored has no
 * MD5, so its ETag is derived from the CRC32C Candybox keeps for every object: the unsigned 32-bit
 * CRC32C left-padded to 32 hex chars, e.g. {@code crc32c=0x8f3a2b1c -> "000000008f3a2b1c"}. Such an
 * object stored as {@code N > 1} parts gets the shape {@code <crc>-N}, where the node's content tag
 * is the CRC32C of the part CRCs. It is <em>not</em> an MD5, so a client that compares it with a
 * locally computed MD5 fails for these objects. See {@code S3_GATEWAY_PLAN.md} §8.
 */
final class Etag {

    private Etag() {
    }

    /** Returns the quoted ETag string (including the surrounding double quotes) for a CRC32C value. */
    static String of(int crc32c) {
        return '"' + unquoted(crc32c) + '"';
    }

    /** Returns the bare ETag hex (no surrounding quotes), e.g. for XML list entries. */
    static String unquoted(int crc32c) {
        return String.format("%032x", crc32c & 0xffffffffL);
    }

    /**
     * The object ETag (quoted) for a stored Candy's content tag and part count: every response that
     * describes the object (PUT, CompleteMultipartUpload, HEAD, GET, ListObjects, CopyObject) uses
     * this so the value never depends on which API is asked.
     */
    static String of(int crc32c, int partCount) {
        return '"' + unquoted(crc32c, partCount) + '"';
    }

    /**
     * The bare object ETag: {@code <crc>} for a single-part Candy, {@code <crc>-N} for one stored as
     * {@code N > 1} parts (a multipart upload, or a zero-copy copy of one), where {@code crc} is the
     * node's content tag (the CRC32C of the part CRCs for a multipart Candy).
     */
    static String unquoted(int crc32c, int partCount) {
        return partCount > 1 ? unquoted(crc32c) + "-" + partCount : unquoted(crc32c);
    }

    /** The quoted object ETag for the metadata a node returned: the stored one, else the CRC form. */
    static String of(CandyInfo info) {
        return '"' + unquoted(info) + '"';
    }

    /** The bare object ETag for the metadata a node returned: the stored one, else the CRC form. */
    static String unquoted(CandyInfo info) {
        return info.etag() != null ? info.etag().render()
                : unquoted(info.crc32c(), info.partCount());
    }

    /**
     * The bare ETag of a listed object, or {@code null} when the node predates list content tags
     * ({@code partCount == 0}).
     */
    static String unquoted(Listing.Entry e) {
        if (e.etag() != null) {
            return e.etag().render();
        }
        return e.partCount() > 0 ? unquoted(e.crc32c(), e.partCount()) : null;
    }

    /** The bare ETag of an uploaded part: its MD5, else (from an older node) the CRC form. */
    static String unquoted(PartUploadInfo part) {
        return part.md5Hex() != null ? part.md5Hex() : unquoted(part.crc32c());
    }

    /** The quoted single-PUT ETag of {@code body}: its MD5, which is what the node stores. */
    static String ofBody(byte[] body) {
        return ofMd5(ObjectEtag.newMd5().digest(body));
    }

    /** The quoted single-PUT ETag for a body whose MD5 is {@code md5}. */
    static String ofMd5(byte[] md5) {
        return '"' + ObjectEtag.toHex(md5) + '"';
    }

    /**
     * Whether a parsed part ETag is in the CRC form (so its {@code crc32c} is the part's CRC32C)
     * rather than an MD5, whose low 32 bits say nothing about the CRC32C.
     */
    static boolean isCrcForm(PartUploadInfo parsed) {
        return parsed.md5Hex() == null || parsed.md5Hex().startsWith("000000000000000000000000");
    }

    /**
     * Parses a part ETag the client sends back in CompleteMultipartUpload: the CRC32C it encodes
     * (the low 8 hex digits, as {@link #parseCrc32cHex}) and, when it is exactly 32 hex digits (an
     * MD5 ETag, or a padded CRC-form ETag), those digits, which the node matches against the part's
     * recorded MD5.
     *
     * @throws S3Exception {@link S3ErrorCode#INVALID_ARGUMENT} if the ETag is not in a format
     *                     Candybox produces
     */
    static PartUploadInfo parsePartEtag(int partNumber, String etag) {
        int crc = parseCrc32cHex(etag);
        String hex = etag.trim();
        if (hex.startsWith("\"") && hex.endsWith("\"") && hex.length() >= 2) {
            hex = hex.substring(1, hex.length() - 1);
        }
        String md5Hex;
        try {
            md5Hex = ObjectEtag.normalizeMd5Hex(hex);
        } catch (IllegalArgumentException e) {
            md5Hex = null;
        }
        return new PartUploadInfo(partNumber, crc, 0, md5Hex); // the length is server-known
    }

    /**
     * Parses one entity tag from a conditional header ({@code If-Match}, {@code If-None-Match},
     * {@code x-amz-copy-source-if-match}, a DeleteObjects {@code <ETag>}) into the content tag the
     * node compares. Strict, unlike {@link #parseCrc32cHex}: only the exact forms Candybox produces
     * (quotes optional) parse: a stored MD5 ETag {@code <md5>} / {@code <md5>-N} (N >= 1) becomes
     * an MD5-kind tag, and the legacy {@link #of(int, int)} form {@code <crc>} / {@code <crc>-N}
     * (N >= 2) a CRC32C-kind tag; the node matches each only against an object of its kind. Anything else, including a weak {@code W/} tag under this
     * strong comparison, is {@link CandyPrecondition.ContentTag#UNMATCHABLE}, so it fails
     * {@code If-Match} (412) and never matches in {@code If-None-Match}, rather than being rejected
     * as a malformed request.
     */
    static CandyPrecondition.ContentTag parseTag(String etag) {
        return parseTag(etag, false);
    }

    /**
     * {@link #parseTag(String)}; with {@code weak} the RFC 9110 §8.8.3.2 weak comparison applies,
     * so a {@code W/} prefix is ignored (used for {@code If-None-Match}, never for
     * {@code If-Match}, which needs strong comparison).
     */
    static CandyPrecondition.ContentTag parseTag(String etag, boolean weak) {
        if (etag == null) {
            return CandyPrecondition.ContentTag.UNMATCHABLE;
        }
        String s = etag.trim();
        if (weak && s.startsWith("W/")) {
            s = s.substring(2);
        }
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            s = s.substring(1, s.length() - 1);
        }
        int count = -1; // no "-N" suffix
        int dash = s.indexOf('-');
        if (dash >= 0) {
            String suffix = s.substring(dash + 1);
            s = s.substring(0, dash);
            if (suffix.isEmpty() || suffix.length() > 5 || !suffix.chars().allMatch(Etag::isDigit)) {
                return CandyPrecondition.ContentTag.UNMATCHABLE;
            }
            count = Integer.parseInt(suffix);
            if (count < 1) {
                return CandyPrecondition.ContentTag.UNMATCHABLE;
            }
        }
        if (s.length() != 32 || !s.chars().allMatch(Etag::isHex)) {
            return CandyPrecondition.ContentTag.UNMATCHABLE;
        }
        if (!s.startsWith("000000000000000000000000")) {
            // A stored MD5 ETag: "<md5>" (single PUT) or "<md5>-N" (multipart, N >= 1).
            return CandyPrecondition.ContentTag.md5(s, Math.max(count, 0));
        }
        // The legacy CRC32C form: "<crc>" or "<crc>-N" with N >= 2 ("<crc>-1" is never produced).
        if (count == 1) {
            return CandyPrecondition.ContentTag.UNMATCHABLE;
        }
        return new CandyPrecondition.ContentTag((int) Long.parseLong(s.substring(24), 16),
                Math.max(count, 1));
    }

    private static boolean isDigit(int c) {
        return c >= '0' && c <= '9';
    }

    private static boolean isHex(int c) {
        return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    }

    /**
     * Parses a quoted or unquoted ETag that this class produced back to the CRC32C int. Lenient about
     * a possible {@code -N} multipart suffix (which is dropped — the CRC is the part of interest).
     *
     * @throws S3Exception {@link S3ErrorCode#INVALID_ARGUMENT} if the ETag is not in the format
     *                     Candybox produces
     */
    static int parseCrc32cHex(String etag) {
        if (etag == null) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Missing ETag");
        }
        String s = etag.trim();
        if (s.startsWith("\"") && s.endsWith("\"") && s.length() >= 2) {
            s = s.substring(1, s.length() - 1);
        }
        int dash = s.indexOf('-');
        if (dash >= 0) {
            s = s.substring(0, dash);
        }
        if (s.length() < 8) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Malformed ETag: " + etag);
        }
        // Take the low 8 hex chars (the CRC32C). Higher chars are the zero-padding.
        String hex = s.substring(s.length() - 8);
        try {
            return (int) (Long.parseLong(hex, 16) & 0xffffffffL);
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Malformed ETag: " + etag);
        }
    }
}
