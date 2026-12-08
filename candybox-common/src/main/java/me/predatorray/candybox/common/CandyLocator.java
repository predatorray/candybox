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

import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.checksum.Crc32c;

/**
 * The compact LSM value: a pointer to where a Candy's bytes live (in Syrups), plus the metadata the
 * read path needs without touching the data. The LSM tree stores only these, never Candy bytes.
 *
 * <p>The {@link #hlc()} is the LWW key. A {@link LocatorType#DELETE} tombstone carries no parts and
 * shadows any earlier PUT for the key until it is GC'd under the bottommost-level + time-bound rule.
 *
 * <p><b>v2 shape (post multipart):</b> a Candy's bytes are described as an ordered {@code List<Part>}.
 * A single-PUT or {@code copy/rename} produces a one-element list; a multipart-uploaded Candy stitches
 * its parts together in part-number order. Each {@link Part} is internally uniform-chunked with its
 * own end-to-end CRC32C — short-tail chunks therefore only sit at part boundaries, where the read path
 * knows to look (see {@code MULTIPART_RANGE_PLAN.md}). The v1-shaped accessors
 * ({@link #contentLength()}, {@link #chunkSize()}, {@link #crc32c()}, {@link #segments()}) are kept
 * for callers that don't care about parts — derived from the part list.
 *
 * @param hlc             the HLC timestamp (LWW key)
 * @param type            PUT or DELETE
 * @param contentType     optional MIME-ish content type (nullable)
 * @param userMetadata    small user metadata map (never null; empty if none)
 * @param createdAtMillis wall-clock creation time, informational only
 * @param parts           the Candy's bytes as an ordered list of parts; empty for tombstone. Parts
 *                        are stored without their {@link Part#md5Hex()}
 * @param acl             the object's owner and grants
 * @param etag            the stored S3 entity tag (locator format v4), or {@code null} for a Candy
 *                        written before ETags were stored (and for tombstones); see
 *                        {@link ObjectEtag}
 * @param headers         the stored standard S3 object headers ({@code Cache-Control},
 *                        {@code Content-Disposition}, ...), locator v4 extension field 2; never
 *                        null, {@link ObjectHeaders#EMPTY} when none (and for tombstones)
 * @param tags            the object's S3 tag set, locator v4 extension field 3; never null,
 *                        {@link ObjectTags#EMPTY} when none (and for tombstones)
 * @param extensions      extension fields this reader does not understand, preserved unchanged
 *                        (see {@link LocatorExtension}); never null
 */
public record CandyLocator(
        Hlc hlc,
        LocatorType type,
        String contentType,
        Map<String, String> userMetadata,
        long createdAtMillis,
        List<Part> parts,
        ObjectAcl acl,
        ObjectEtag etag,
        ObjectHeaders headers,
        ObjectTags tags,
        List<LocatorExtension> extensions) {

    public CandyLocator {
        if (hlc == null || type == null) {
            throw new IllegalArgumentException("hlc and type are required");
        }
        userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
        parts = parts == null ? List.of() : List.copyOf(parts.stream().map(Part::withoutMd5).toList());
        acl = acl == null ? ObjectAcl.NONE : acl;
        if (type == LocatorType.DELETE && !parts.isEmpty()) {
            throw new IllegalArgumentException("DELETE tombstone must carry no parts");
        }
        if (type == LocatorType.DELETE && etag != null) {
            throw new IllegalArgumentException("DELETE tombstone must carry no ETag");
        }
        if (etag != null && etag.isMultipart() && etag.multipartCount() != parts.size()) {
            throw new IllegalArgumentException("a multipart ETag's part count ("
                    + etag.multipartCount() + ") must equal the locator's (" + parts.size() + ")");
        }
        headers = ObjectHeaders.orEmpty(headers);
        if (type == LocatorType.DELETE && !headers.isEmpty()) {
            throw new IllegalArgumentException("DELETE tombstone must carry no object headers");
        }
        tags = ObjectTags.orEmpty(tags);
        if (type == LocatorType.DELETE && !tags.isEmpty()) {
            throw new IllegalArgumentException("DELETE tombstone must carry no object tags");
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        if (extensions.stream().map(LocatorExtension::tag).distinct().count() != extensions.size()) {
            throw new IllegalArgumentException("duplicate extension field");
        }
        if (type == LocatorType.DELETE && !extensions.isEmpty()) {
            throw new IllegalArgumentException("DELETE tombstone must carry no extension fields");
        }
    }

    /** A locator without object tags (pre-tagging shape). */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts,
                        ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers,
                        List<LocatorExtension> extensions) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, acl, etag, headers,
                ObjectTags.EMPTY, extensions);
    }

    /** A locator with object headers and tags but no preserved extension fields. */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts,
                        ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers, ObjectTags tags) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, acl, etag, headers,
                tags, List.of());
    }

    /** A locator with object headers but no tags and no preserved extension fields. */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts,
                        ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, acl, etag, headers,
                ObjectTags.EMPTY, List.of());
    }

    /** A locator with no object headers and no preserved extension fields. */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts,
                        ObjectAcl acl, ObjectEtag etag) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, acl, etag,
                ObjectHeaders.EMPTY);
    }

    /** v3-shaped constructor: no stored ETag. */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts,
                        ObjectAcl acl) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, acl, null);
    }

    /** v2-shaped constructor: no owner / object grants ({@link ObjectAcl#NONE}). */
    public CandyLocator(Hlc hlc, LocatorType type, String contentType,
                        Map<String, String> userMetadata, long createdAtMillis, List<Part> parts) {
        this(hlc, type, contentType, userMetadata, createdAtMillis, parts, ObjectAcl.NONE);
    }

    /** The same locator with a different ACL — the metadata-only PutObjectAcl rewrite reuses the
     * parts verbatim, so no bytes move and GC's segment refcounts are undisturbed. */
    public CandyLocator withAcl(Hlc newHlc, ObjectAcl newAcl) {
        return new CandyLocator(newHlc, type, contentType, userMetadata, createdAtMillis, parts,
                newAcl, etag, headers, tags, extensions);
    }

    /** The same locator with a different tag set — the metadata-only PutObjectTagging rewrite
     * reuses the parts, ETag and creation time verbatim, so Last-Modified and the ETag stay. */
    public CandyLocator withTags(Hlc newHlc, ObjectTags newTags) {
        return new CandyLocator(newHlc, type, contentType, userMetadata, createdAtMillis, parts,
                acl, etag, headers, newTags, extensions);
    }

    public boolean isTombstone() {
        return type == LocatorType.DELETE;
    }

    /**
     * Total Candy length in bytes, summed across parts. {@code 0} for tombstones.
     */
    public long contentLength() {
        long total = 0;
        for (Part p : parts) {
            total += p.partLength();
        }
        return total;
    }

    /**
     * The first part's chunk size, or {@code 0} for tombstones. Useful for v1-style single-part
     * callers (heuristics like memtable-size accounting); multipart callers should walk {@link #parts()}
     * for per-part chunk sizes.
     */
    public int chunkSize() {
        return parts.isEmpty() ? 0 : parts.get(0).chunkSize();
    }

    /**
     * Convenience CRC accessor preserved for v1-style callers:
     * <ul>
     *   <li>tombstone → {@code 0}</li>
     *   <li>single-part → that part's end-to-end CRC32C (identical to the v1 whole-object CRC)</li>
     *   <li>multipart → first part's CRC; multipart-aware callers should walk {@link #parts()}, or
     *   use {@link #etagCrc32c()} for a tag that covers every part</li>
     * </ul>
     */
    public int crc32c() {
        return parts.isEmpty() ? 0 : parts.get(0).crc32c();
    }

    /** The number of parts (client parts for a multipart Candy); {@code 0} for tombstones. */
    public int partCount() {
        return parts.size();
    }

    /**
     * The content tag a Candy's ETag is derived from, stable for as long as the locator's parts are:
     * <ul>
     *   <li>tombstone → {@code 0}</li>
     *   <li>single-part → that part's end-to-end CRC32C (the whole-object CRC, same as
     *   {@link #crc32c()})</li>
     *   <li>multipart → CRC32C over the big-endian concatenation of every part's CRC32C, in part
     *   order, so a change to any part changes the tag (S3's {@code MD5(MD5s)-N}, in CRC32C)</li>
     * </ul>
     * A zero-copy copy or rename shares the parts, so it keeps the same tag.
     */
    public int etagCrc32c() {
        if (parts.size() <= 1) {
            return crc32c();
        }
        byte[] crcs = new byte[parts.size() * Integer.BYTES];
        for (int i = 0; i < parts.size(); i++) {
            int c = parts.get(i).crc32c();
            crcs[i * 4] = (byte) (c >>> 24);
            crcs[i * 4 + 1] = (byte) (c >>> 16);
            crcs[i * 4 + 2] = (byte) (c >>> 8);
            crcs[i * 4 + 3] = (byte) c;
        }
        return Crc32c.of(crcs);
    }

    /**
     * Flattened Syrup segments across every part, in object order. Equivalent to the v1
     * {@code segments} field for single-part locators; multipart locators preserve part boundaries
     * via {@link #parts()} but this accessor exists for callers that only need the Syrup-reference
     * set (GC, SSTable flush bookkeeping, etc.).
     */
    public List<SegmentRef> segments() {
        if (parts.isEmpty()) {
            return List.of();
        }
        if (parts.size() == 1) {
            return parts.get(0).segments();
        }
        java.util.ArrayList<SegmentRef> all = new java.util.ArrayList<>();
        for (Part p : parts) {
            all.addAll(p.segments());
        }
        return java.util.Collections.unmodifiableList(all);
    }

    /** Builds a tombstone locator for a deletion at the given HLC. */
    public static CandyLocator tombstone(Hlc hlc, long createdAtMillis) {
        return new CandyLocator(hlc, LocatorType.DELETE, null, Map.of(), createdAtMillis, List.of());
    }

    /** Builds a single-part PUT locator (the common case for normal PUT / copy / rename). */
    public static CandyLocator singlePart(Hlc hlc, long contentLength, int chunkSize, String contentType,
                                          Map<String, String> userMetadata, int crc32c,
                                          long createdAtMillis, List<SegmentRef> segments) {
        return singlePart(hlc, contentLength, chunkSize, contentType, userMetadata, crc32c,
                createdAtMillis, segments, ObjectAcl.NONE);
    }

    /** {@link #singlePart} with the owner/grants the write path stamps (locator format v3). */
    public static CandyLocator singlePart(Hlc hlc, long contentLength, int chunkSize, String contentType,
                                          Map<String, String> userMetadata, int crc32c,
                                          long createdAtMillis, List<SegmentRef> segments,
                                          ObjectAcl acl) {
        return singlePart(hlc, contentLength, chunkSize, contentType, userMetadata, crc32c,
                createdAtMillis, segments, acl, null);
    }

    /** {@link #singlePart} also storing the object's S3 ETag (locator format v4). */
    public static CandyLocator singlePart(Hlc hlc, long contentLength, int chunkSize, String contentType,
                                          Map<String, String> userMetadata, int crc32c,
                                          long createdAtMillis, List<SegmentRef> segments,
                                          ObjectAcl acl, ObjectEtag etag) {
        return singlePart(hlc, contentLength, chunkSize, contentType, userMetadata, crc32c,
                createdAtMillis, segments, acl, etag, ObjectHeaders.EMPTY);
    }

    /** {@link #singlePart} also storing the standard object headers (locator v4 field 2). */
    public static CandyLocator singlePart(Hlc hlc, long contentLength, int chunkSize, String contentType,
                                          Map<String, String> userMetadata, int crc32c,
                                          long createdAtMillis, List<SegmentRef> segments,
                                          ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers) {
        return singlePart(hlc, contentLength, chunkSize, contentType, userMetadata, crc32c,
                createdAtMillis, segments, acl, etag, headers, ObjectTags.EMPTY);
    }

    /** {@link #singlePart} also storing the object's tag set (locator v4 field 3). */
    public static CandyLocator singlePart(Hlc hlc, long contentLength, int chunkSize, String contentType,
                                          Map<String, String> userMetadata, int crc32c,
                                          long createdAtMillis, List<SegmentRef> segments,
                                          ObjectAcl acl, ObjectEtag etag, ObjectHeaders headers,
                                          ObjectTags tags) {
        Part part = new Part(contentLength, chunkSize, crc32c, segments);
        return new CandyLocator(hlc, LocatorType.PUT, contentType, userMetadata, createdAtMillis,
                List.of(part), acl, etag, headers, tags);
    }
}
