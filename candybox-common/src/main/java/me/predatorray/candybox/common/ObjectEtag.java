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
package me.predatorray.candybox.common;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

/**
 * The S3-visible entity tag a Candy was stored with: an MD5 digest plus, for an object assembled by
 * a multipart upload, the number of parts it was assembled from.
 *
 * <ul>
 *   <li>single PUT → {@code md5Hex} is the MD5 of the object's bytes, {@code multipartCount == 0},
 *   rendered as {@code <md5Hex>};</li>
 *   <li>multipart upload of {@code N >= 1} parts → {@code md5Hex} is the MD5 of the concatenated
 *   binary MD5s of the parts in part order, {@code multipartCount == N}, rendered as
 *   {@code <md5Hex>-N} (the AWS S3 algorithm, including {@code -1} for a one-part upload).</li>
 * </ul>
 *
 * <p>It is metadata only: object integrity is still checked with the per-part and per-chunk CRC32C.
 * A Candy written before ETags were stored has no {@code ObjectEtag}; callers fall back to the
 * CRC32C-derived content tag for it.
 *
 * @param md5Hex         32 lowercase hex characters
 * @param multipartCount {@code 0} for a single PUT, else the number of multipart parts
 */
public record ObjectEtag(String md5Hex, int multipartCount) {

    /** Bytes in an MD5 digest. */
    public static final int MD5_BYTES = 16;

    private static final HexFormat HEX = HexFormat.of();

    public ObjectEtag {
        md5Hex = normalizeMd5Hex(md5Hex);
        if (multipartCount < 0) {
            throw new IllegalArgumentException("multipartCount must be non-negative");
        }
    }

    /** The ETag of a single PUT whose bytes have the given MD5 digest. */
    public static ObjectEtag singlePart(byte[] md5) {
        return new ObjectEtag(toHex(md5), 0);
    }

    /**
     * The AWS multipart ETag: MD5 over the concatenated binary MD5s of {@code partMd5Hex}, in order,
     * tagged with the part count.
     */
    public static ObjectEtag multipart(List<String> partMd5Hex) {
        if (partMd5Hex == null || partMd5Hex.isEmpty()) {
            throw new IllegalArgumentException("a multipart ETag needs at least one part");
        }
        MessageDigest md5 = newMd5();
        for (String part : partMd5Hex) {
            md5.update(fromHex(part));
        }
        return new ObjectEtag(toHex(md5.digest()), partMd5Hex.size());
    }

    /** True for the {@code <md5>-N} multipart form. */
    public boolean isMultipart() {
        return multipartCount > 0;
    }

    /** The bare (unquoted) ETag text: {@code <md5Hex>} or {@code <md5Hex>-N}. */
    public String render() {
        return isMultipart() ? md5Hex + "-" + multipartCount : md5Hex;
    }

    /** The 16 digest bytes. */
    public byte[] md5() {
        return fromHex(md5Hex);
    }

    /** A fresh MD5 {@link MessageDigest} (every Java platform provides MD5). */
    public static MessageDigest newMd5() {
        try {
            return MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is not available", e);
        }
    }

    /** Lowercase hex of a 16-byte MD5 digest. */
    public static String toHex(byte[] md5) {
        if (md5 == null || md5.length != MD5_BYTES) {
            throw new IllegalArgumentException("an MD5 digest has " + MD5_BYTES + " bytes");
        }
        return HEX.formatHex(md5);
    }

    /** The 16 bytes of a 32-character hex MD5. */
    public static byte[] fromHex(String md5Hex) {
        return HEX.parseHex(normalizeMd5Hex(md5Hex));
    }

    /**
     * Validates and lowercases a 32-character hex MD5.
     *
     * @throws IllegalArgumentException if it is not 32 hex characters
     */
    public static String normalizeMd5Hex(String md5Hex) {
        if (md5Hex == null || md5Hex.length() != MD5_BYTES * 2) {
            throw new IllegalArgumentException("an MD5 hex digest has " + (MD5_BYTES * 2)
                    + " characters");
        }
        for (int i = 0; i < md5Hex.length(); i++) {
            char c = md5Hex.charAt(i);
            if (!(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F')) {
                throw new IllegalArgumentException("not a hex MD5 digest: " + md5Hex);
            }
        }
        return md5Hex.toLowerCase(Locale.ROOT);
    }
}
