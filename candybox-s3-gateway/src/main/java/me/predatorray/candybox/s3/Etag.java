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

import me.predatorray.candybox.common.CandyPrecondition;

/**
 * Derives the S3 {@code ETag} header from the CRC32C that Candybox already stores for every object.
 *
 * <p>The value is the unsigned 32-bit CRC32C left-padded to 32 hex chars (so it has the visual shape
 * of an MD5 ETag), e.g. {@code crc32c=0x8f3a2b1c -> "000000008f3a2b1c"}. It is deterministic and stable
 * across PUT/GET/HEAD/List for the same bytes, and needs no extra storage. An object stored as
 * {@code N > 1} parts gets S3's multipart shape {@code <crc>-N}, where the node's content tag is the
 * CRC32C of the part CRCs, from CompleteMultipartUpload, HEAD, GET, List and CopyObject alike.
 *
 * <p><b>v1 limitation:</b> this is <em>not</em> the MD5 that real S3 returns, so a client that
 * independently computes MD5 and strictly compares may warn. Real MD5 ETags are a deferred feature
 * (they require a new object-metadata layer to persist the digest); when that lands, only this class
 * changes. See {@code S3_GATEWAY_PLAN.md} §8, §16.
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

    /** {@link #of(int, int)} for the metadata a node returned. */
    static String of(me.predatorray.candybox.client.CandyboxClient.CandyInfo info) {
        return of(info.crc32c(), info.partCount());
    }

    /** {@link #unquoted(int, int)} for the metadata a node returned. */
    static String unquoted(me.predatorray.candybox.client.CandyboxClient.CandyInfo info) {
        return unquoted(info.crc32c(), info.partCount());
    }

    /**
     * Parses one entity tag from a conditional header ({@code If-Match}, {@code If-None-Match},
     * {@code x-amz-copy-source-if-match}, a DeleteObjects {@code <ETag>}) into the content tag the
     * node compares. Strict, unlike {@link #parseCrc32cHex}: only the exact form {@link #of(int, int)}
     * produces (quotes optional) parses. Anything else, including a weak {@code W/} tag under this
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
        int partCount = 1;
        int dash = s.indexOf('-');
        if (dash >= 0) {
            String count = s.substring(dash + 1);
            s = s.substring(0, dash);
            if (count.isEmpty() || count.length() > 5 || !count.chars().allMatch(Etag::isDigit)) {
                return CandyPrecondition.ContentTag.UNMATCHABLE;
            }
            partCount = Integer.parseInt(count);
            if (partCount < 2) {
                return CandyPrecondition.ContentTag.UNMATCHABLE; // "<crc>-1" is never produced
            }
        }
        if (s.length() != 32 || !s.chars().allMatch(Etag::isHex)
                || !s.startsWith("000000000000000000000000")) {
            return CandyPrecondition.ContentTag.UNMATCHABLE;
        }
        return new CandyPrecondition.ContentTag((int) Long.parseLong(s.substring(24), 16), partCount);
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
