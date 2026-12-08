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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import me.predatorray.candybox.client.CandyboxClient.CandyInfo;
import me.predatorray.candybox.client.CandyboxClient.Listing;
import me.predatorray.candybox.client.CandyboxClient.MultipartListing;
import me.predatorray.candybox.client.CandyboxClient.PartListing;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.client.CandyboxClient.RangeBytes;
import me.predatorray.candybox.client.CandyboxClient.UploadEntry;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.Grant;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.checksum.Crc32c;
import me.predatorray.candybox.common.exception.BoxAlreadyExistsException;
import me.predatorray.candybox.common.exception.BoxNotEmptyException;
import me.predatorray.candybox.common.exception.BoxNotFoundException;
import me.predatorray.candybox.common.exception.CandyNotFoundException;

/**
 * A hand-written in-memory {@link CandyStore} for unit tests — no sockets, no BookKeeper. Models the
 * Box/Candy semantics and the failure modes the gateway must translate (missing box/key, box exists,
 * box not empty). Keys are kept sorted per Box so listing/pagination behave like the real engine.
 */
final class FakeCandyStore implements CandyStore {

    /** {@code crc32c} is the content tag, {@code partCount} the stored part count and {@code etag}
     * the stored MD5 ETag, as a node reports them (a multipart object's tag is the CRC32C of its
     * part CRCs; a legacy object has no stored ETag). */
    private record Obj(byte[] data, String contentType, Map<String, String> meta, int crc32c, long created,
                       int partCount, ObjectEtag etag, ObjectHeaders headers) {
        Obj(byte[] data, String contentType, Map<String, String> meta, int crc32c, long created,
            int partCount, ObjectEtag etag) {
            this(data, contentType, meta, crc32c, created, partCount, etag, ObjectHeaders.EMPTY);
        }
    }

    /** Simulates a node that predates stored ETags: writes store no MD5 and parts report none. */
    boolean legacyEtags;

    /** Streamed puts and parts (#248) received; each reads its body to the end before storing. */
    int streamedPuts;
    int streamedParts;

    @Override
    public void putCandyStream(String box, String key, java.io.InputStream data,
                               String contentType, Map<String, String> userMetadata,
                               ObjectHeaders headers, String owner, List<String> grants,
                               CandyPrecondition precondition) {
        streamedPuts++;
        CandyStore.super.putCandyStream(box, key, data, contentType, userMetadata, headers, owner,
                grants, precondition);
    }

    @Override
    public void putCandyStream(String box, String key, java.io.InputStream data,
                               String contentType, Map<String, String> userMetadata,
                               ObjectHeaders headers, ObjectTags tags, String owner,
                               List<String> grants, CandyPrecondition precondition) {
        putCandyStream(box, key, data, contentType, userMetadata, headers, owner, grants,
                precondition);
        setTags(box, key, tags);
    }

    @Override
    public PartUploadInfo uploadPartStream(String box, String key, String uploadId,
                                           int partNumber, java.io.InputStream data) {
        streamedParts++;
        upload(box, uploadId); // like the node's stream begin: a missing upload fails unread
        return CandyStore.super.uploadPartStream(box, key, uploadId, partNumber, data);
    }

    private String md5Hex(byte[] data) {
        return legacyEtags ? null : ObjectEtag.toHex(ObjectEtag.newMd5().digest(data));
    }

    private final Map<String, TreeMap<String, Obj>> boxes = new LinkedHashMap<>();

    // ---- ACL state (simple maps, mirroring the node-side stores) ----------------------------
    private final Map<String, BoxAcl> boxAcls = new LinkedHashMap<>();
    private final Map<String, ObjectAcl> objectAcls = new LinkedHashMap<>();
    /** Per-object tag sets (box/key), kept beside the objects like the ACLs. */
    private final Map<String, ObjectTags> objectTags = new LinkedHashMap<>();

    private ObjectTags tagsOf(String box, String key) {
        return objectTags.getOrDefault(box + "/" + key, ObjectTags.EMPTY);
    }

    private void setTags(String box, String key, ObjectTags tags) {
        if (tags == null || tags.isEmpty()) {
            objectTags.remove(box + "/" + key);
        } else {
            objectTags.put(box + "/" + key, tags);
        }
    }

    @Override
    public void setCandyTags(String box, String key, ObjectTags tags) {
        obj(box, key);
        setTags(box, key, tags);
    }

    @Override
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, ObjectHeaders headers, ObjectTags tags,
                         String owner, List<String> grants, CandyPrecondition precondition) {
        putCandy(box, key, data, contentType, userMetadata, headers, owner, grants, precondition);
        setTags(box, key, tags);
    }

    @Override
    public CandyInfo copyCandyReplacingTags(String box, String srcKey, String dstKey,
                                            String owner, List<String> grants,
                                            CandyPrecondition precondition,
                                            CandyPrecondition sourcePrecondition,
                                            String contentType, Map<String, String> userMetadata,
                                            ObjectHeaders headers, ObjectTags tags) {
        if (userMetadata != null) {
            copyCandyReplacingMetadata(box, srcKey, dstKey, owner, grants, precondition,
                    sourcePrecondition, contentType, userMetadata, headers);
        } else {
            copyCandy(box, srcKey, dstKey, owner, grants, precondition, sourcePrecondition);
        }
        setTags(box, dstKey, tags);
        return headCandy(box, dstKey);
    }

    @Override
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers,
                                        ObjectTags tags) {
        String uploadId = createMultipartUpload(box, key, contentType, userMetadata, headers);
        uploads.get(box).get(uploadId).tags = ObjectTags.orEmpty(tags);
        return uploadId;
    }

    @Override
    public java.util.Optional<BoxAcl> getBoxAcl(String box) {
        // Like CandyboxClient.getBoxAcl: a missing Box is BoxNotFound, not a legacy (ACL-less) Box.
        box(box);
        return java.util.Optional.ofNullable(boxAcls.get(box));
    }

    @Override
    public void setBoxAcl(String box, BoxAcl acl) {
        boxAcls.put(box, acl);
    }

    @Override
    public ObjectAcl getCandyAcl(String box, String key) {
        obj(box, key); // throws CandyNotFound when absent, like the engine
        return objectAcls.getOrDefault(box + "/" + key, ObjectAcl.NONE);
    }

    @Override
    public void setCandyAcl(String box, String key, ObjectAcl acl) {
        obj(box, key);
        objectAcls.put(box + "/" + key, acl);
    }

    @Override
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, String owner, List<String> grants) {
        putCandy(box, key, data, contentType, userMetadata);
        objectAcls.put(box + "/" + key,
                new ObjectAcl(owner, grants.stream().map(Grant::parse).toList()));
    }

    @Override
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String owner,
                               List<String> grants) {
        CandyInfo info = copyCandy(box, srcKey, dstKey);
        objectAcls.put(box + "/" + dstKey,
                new ObjectAcl(owner, grants.stream().map(Grant::parse).toList()));
        return info;
    }

    // ---- conditional writes: checked against the current object, like the partition owner ------

    private void check(String box, String key, CandyPrecondition precondition) {
        Obj o = box(box).get(key);
        if (o == null) {
            precondition.check(false, 0, 0, 0);
        } else {
            precondition.check(true, o.crc32c(), o.partCount(), o.etag(), o.created());
        }
    }

    @Override
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, String owner, List<String> grants,
                         CandyPrecondition precondition) {
        check(box, key, precondition);
        putCandy(box, key, data, contentType, userMetadata, owner, grants);
    }

    @Override
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, ObjectHeaders headers, String owner,
                         List<String> grants, CandyPrecondition precondition) {
        putCandy(box, key, data, contentType, userMetadata, owner, grants, precondition);
        Obj o = obj(box, key);
        box(box).put(key, new Obj(o.data(), o.contentType(), o.meta(), o.crc32c(), o.created(),
                o.partCount(), o.etag(), ObjectHeaders.orEmpty(headers)));
    }

    @Override
    public void deleteCandy(String box, String key, CandyPrecondition precondition) {
        check(box, key, precondition);
        deleteCandy(box, key);
    }

    @Override
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String owner,
                               List<String> grants, CandyPrecondition precondition,
                               CandyPrecondition sourcePrecondition) {
        Obj src = obj(box, srcKey);
        sourcePrecondition.check(true, src.crc32c(), src.partCount(), src.etag(), src.created());
        check(box, dstKey, precondition);
        return copyCandy(box, srcKey, dstKey, owner, grants);
    }

    @Override
    public CandyInfo copyCandyReplacingMetadata(String box, String srcKey, String dstKey,
                                                String owner, List<String> grants,
                                                CandyPrecondition precondition,
                                                CandyPrecondition sourcePrecondition,
                                                String contentType,
                                                Map<String, String> userMetadata) {
        return copyCandyReplacingMetadata(box, srcKey, dstKey, owner, grants, precondition,
                sourcePrecondition, contentType, userMetadata, ObjectHeaders.EMPTY);
    }

    @Override
    public CandyInfo copyCandyReplacingMetadata(String box, String srcKey, String dstKey,
                                                String owner, List<String> grants,
                                                CandyPrecondition precondition,
                                                CandyPrecondition sourcePrecondition,
                                                String contentType,
                                                Map<String, String> userMetadata,
                                                ObjectHeaders headers) {
        Obj src = obj(box, srcKey);
        sourcePrecondition.check(true, src.crc32c(), src.partCount(), src.etag(), src.created());
        check(box, dstKey, precondition);
        // Same bytes: the copy keeps the source's content tag, part count and stored ETag.
        box(box).put(dstKey, new Obj(src.data(), contentType, Map.copyOf(userMetadata),
                src.crc32c(), System.currentTimeMillis(), src.partCount(), src.etag(),
                ObjectHeaders.orEmpty(headers)));
        setTags(box, dstKey, tagsOf(box, srcKey));
        objectAcls.put(box + "/" + dstKey,
                new ObjectAcl(owner, grants.stream().map(Grant::parse).toList()));
        return headCandy(box, dstKey);
    }

    @Override
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte,
                                         long minSourceBytesExclusive,
                                         CandyPrecondition sourcePrecondition) {
        upload(box, uploadId);
        Obj src = obj(box, srcKey);
        sourcePrecondition.check(true, src.crc32c(), src.partCount(), src.etag(), src.created());
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte,
                minSourceBytesExclusive);
    }

    @Override
    public CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                             List<PartUploadInfo> parts, String owner,
                                             List<String> grants, CandyPrecondition precondition) {
        upload(box, uploadId);
        check(box, key, precondition);
        return completeMultipartUpload(box, key, uploadId, parts, owner, grants);
    }

    /** Sets an object's last-modified time, for date-conditional tests. */
    void setCreated(String box, String key, long createdAtMillis) {
        Obj o = obj(box, key);
        box(box).put(key, new Obj(o.data(), o.contentType(), o.meta(), o.crc32c(), createdAtMillis,
                o.partCount(), o.etag(), o.headers()));
    }

    /** Per-Box in-flight uploads: box → uploadId → upload. */
    private final Map<String, LinkedHashMap<String, PendingUpload>> uploads = new LinkedHashMap<>();
    private long uploadCounter = 0;

    private static final class PendingUpload {
        final String key;
        final String contentType;
        final Map<String, String> meta;
        ObjectHeaders headers = ObjectHeaders.EMPTY;
        ObjectTags tags = ObjectTags.EMPTY;
        final long createdAtMillis;
        final java.util.TreeMap<Integer, byte[]> parts = new java.util.TreeMap<>();
        /** Each part's recorded MD5 ({@code null} when uploaded with {@link #legacyEtags}). */
        final Map<Integer, String> partMd5s = new java.util.HashMap<>();

        PendingUpload(String key, String contentType, Map<String, String> meta, long createdAtMillis) {
            this.key = key;
            this.contentType = contentType;
            this.meta = meta;
            this.createdAtMillis = createdAtMillis;
        }
    }

    @Override
    public void createBox(String box) {
        if (boxes.containsKey(box)) {
            throw new BoxAlreadyExistsException(box);
        }
        boxes.put(box, new TreeMap<>());
    }

    @Override
    public void deleteBox(String box) {
        TreeMap<String, Obj> b = boxes.get(box);
        if (b == null) {
            throw new BoxNotFoundException(box);
        }
        if (!b.isEmpty()) {
            throw new BoxNotEmptyException(box);
        }
        boxes.remove(box);
        boxAcls.remove(box); // the node drops the ACL document with the Box
    }

    @Override
    public boolean headBox(String box) {
        return boxes.containsKey(box);
    }

    @Override
    public List<String> listBoxes() {
        return new ArrayList<>(boxes.keySet());
    }

    @Override
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata) {
        String md5 = md5Hex(data);
        setTags(box, key, ObjectTags.EMPTY);
        box(box).put(key, new Obj(data.clone(), contentType,
                userMetadata == null ? Map.of() : new LinkedHashMap<>(userMetadata),
                Crc32c.of(data), System.currentTimeMillis(), 1,
                md5 == null ? null : new ObjectEtag(md5, 0)));
    }

    public byte[] getCandy(String box, String key) {
        return obj(box, key).data().clone();
    }

    /** Range reads served so far. */
    int rangeReads;
    /** Runs before each range read is served, with the 1-based read count; lets a test race a write. */
    java.util.function.IntConsumer beforeRangeRead = n -> { };

    @Override
    public RangeBytes getCandyRange(String box, String key, long firstByte, long lastByte) {
        beforeRangeRead.accept(++rangeReads);
        Obj o = obj(box, key);
        long total = o.data().length;
        long resolvedFirst;
        long resolvedLast;
        if (firstByte < 0 && lastByte < 0) {
            throw new IllegalArgumentException("Invalid range: neither bound supplied");
        }
        if (firstByte < 0) {
            long suffix = lastByte;
            if (suffix <= 0) {
                throw new IllegalArgumentException("Suffix range must be positive");
            }
            resolvedFirst = suffix >= total ? 0 : total - suffix;
            resolvedLast = total - 1;
        } else if (lastByte < 0) {
            resolvedFirst = firstByte;
            resolvedLast = total - 1;
        } else {
            resolvedFirst = firstByte;
            resolvedLast = Math.min(lastByte, total - 1);
        }
        if (total == 0 || resolvedFirst >= total || resolvedLast < resolvedFirst) {
            throw new IllegalArgumentException("Range " + firstByte + "-" + lastByte
                    + " not satisfiable");
        }
        int len = (int) (resolvedLast - resolvedFirst + 1);
        byte[] slice = new byte[len];
        System.arraycopy(o.data(), (int) resolvedFirst, slice, 0, len);
        return new RangeBytes(slice, total, len, o.contentType(), o.meta(), o.crc32c());
    }

    @Override
    public CandyInfo headCandy(String box, String key) {
        Obj o = obj(box, key);
        return new CandyInfo(o.data().length, o.contentType(), o.meta(), o.crc32c(), o.created(),
                o.partCount(), o.etag(), o.headers(), tagsOf(box, key));
    }

    @Override
    public void deleteCandy(String box, String key) {
        TreeMap<String, Obj> b = box(box);
        if (b.remove(key) == null) {
            throw new CandyNotFoundException(box, key);
        }
        setTags(box, key, ObjectTags.EMPTY);
    }

    @Override
    public CandyInfo copyCandy(String box, String srcKey, String dstKey) {
        Obj src = obj(box, srcKey);
        // Zero-copy: the copy shares the source's parts, so it keeps the content tag, count and ETag.
        box(box).put(dstKey, new Obj(src.data(), src.contentType(), src.meta(), src.crc32c(),
                System.currentTimeMillis(), src.partCount(), src.etag(), src.headers()));
        setTags(box, dstKey, tagsOf(box, srcKey));
        return headCandy(box, dstKey);
    }

    /** Simulates 0.1 nodes, which ignore the delimiter and return raw keys. */
    boolean ignoreDelimiter;

    @Override
    public Listing listCandies(String box, String prefix, String startAfter, String delimiter,
                               int maxKeys) {
        TreeMap<String, Obj> b = box(box);
        String p = prefix == null ? "" : prefix;
        String delim = ignoreDelimiter || delimiter == null || delimiter.isEmpty() ? null : delimiter;
        List<Listing.Entry> entries = new ArrayList<>();
        List<String> commonPrefixes = new ArrayList<>();
        String last = null;
        String next = null;
        for (Map.Entry<String, Obj> e : b.entrySet()) {
            String key = e.getKey();
            if (!key.startsWith(p) || (startAfter != null && key.compareTo(startAfter) <= 0)) {
                continue;
            }
            int idx = delim == null ? -1 : key.indexOf(delim, p.length());
            String rolled = idx < 0 ? null : key.substring(0, idx + delim.length());
            if (rolled != null && (rolled.equals(last) || rolled.equals(startAfter))) {
                continue; // already emitted, or the cursor is this common prefix
            }
            if (entries.size() + commonPrefixes.size() == maxKeys) {
                next = last;
                break;
            }
            if (rolled != null) {
                commonPrefixes.add(rolled);
                last = rolled;
            } else {
                Obj o = e.getValue();
                entries.add(new Listing.Entry(key, o.data().length, o.created(), o.crc32c(),
                        o.partCount(), o.etag()));
                last = key;
            }
        }
        return new Listing(entries, next, commonPrefixes);
    }

    @Override
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata) {
        box(box); // validate bucket exists
        String uploadId = "upl-" + (++uploadCounter);
        uploads.computeIfAbsent(box, k -> new LinkedHashMap<>()).put(uploadId,
                new PendingUpload(key, contentType,
                        userMetadata == null ? Map.of() : new LinkedHashMap<>(userMetadata),
                        System.currentTimeMillis()));
        return uploadId;
    }

    @Override
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers) {
        String uploadId = createMultipartUpload(box, key, contentType, userMetadata);
        uploads.get(box).get(uploadId).headers = ObjectHeaders.orEmpty(headers);
        return uploadId;
    }

    @Override
    public PartUploadInfo uploadPart(String box, String key, String uploadId, int partNumber,
                                     byte[] data) {
        PendingUpload upload = upload(box, uploadId);
        upload.parts.put(partNumber, data.clone());
        upload.partMd5s.put(partNumber, md5Hex(data));
        return new PartUploadInfo(partNumber, Crc32c.of(data), data.length, md5Hex(data));
    }

    @Override
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte) {
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte, 0);
    }

    Runnable beforePartCopy = () -> { };

    @Override
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte,
                                         long minSourceBytesExclusive) {
        beforePartCopy.run();
        PendingUpload upload = upload(box, uploadId);
        Obj source = obj(box, srcKey);
        long total = source.data().length;
        if (minSourceBytesExclusive > 0 && total <= minSourceBytesExclusive) {
            throw new me.predatorray.candybox.common.exception.SourceTooSmallException(
                    total, minSourceBytesExclusive);
        }
        long resolvedFirst = firstByte < 0 ? 0 : firstByte;
        long resolvedLast = lastByte < 0 ? total - 1 : Math.min(lastByte, total - 1);
        if (total == 0 || resolvedFirst >= total || resolvedLast < resolvedFirst) {
            throw new IllegalArgumentException("Range " + firstByte + "-" + lastByte
                    + " not satisfiable");
        }
        int len = (int) (resolvedLast - resolvedFirst + 1);
        byte[] slice = new byte[len];
        System.arraycopy(source.data(), (int) resolvedFirst, slice, 0, len);
        upload.parts.put(partNumber, slice);
        upload.partMd5s.put(partNumber, md5Hex(slice));
        return new PartUploadInfo(partNumber, Crc32c.of(slice), slice.length, md5Hex(slice));
    }

    @Override
    public CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                             List<PartUploadInfo> parts) {
        PendingUpload upload = upload(box, uploadId);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        java.nio.ByteBuffer partCrcs = java.nio.ByteBuffer.allocate(parts.size() * Integer.BYTES);
        List<String> md5s = new ArrayList<>();
        int lastNum = 0;
        for (PartUploadInfo p : parts) {
            if (p.partNumber() <= lastNum) {
                throw new IllegalArgumentException("Parts must be in ascending order");
            }
            lastNum = p.partNumber();
            byte[] bytes = upload.parts.get(p.partNumber());
            if (bytes == null) {
                throw new IllegalArgumentException("Unknown part " + p.partNumber());
            }
            // As the node: an MD5 part ETag must match the recorded MD5; a CRC-form one (or a bare
            // CRC32C) the part's CRC32C.
            String recordedMd5 = upload.partMd5s.get(p.partNumber());
            boolean md5Match = recordedMd5 != null && recordedMd5.equals(p.md5Hex());
            boolean crcForm = p.md5Hex() == null || p.md5Hex().startsWith("000000000000000000000000");
            if (!md5Match && !(crcForm && Crc32c.of(bytes) == p.crc32c())) {
                throw new me.predatorray.candybox.common.exception.ValidationException(
                        "Part " + p.partNumber() + " ETag does not match the recorded part");
            }
            if (p.checksumCrc32c() != null && p.checksumCrc32c() != Crc32c.of(bytes)) {
                throw new me.predatorray.candybox.common.exception.ValidationException(
                        "InvalidPart: the ChecksumCRC32C of part " + p.partNumber()
                                + " does not match the uploaded part");
            }
            out.write(bytes, 0, bytes.length);
            partCrcs.putInt(Crc32c.of(bytes));
            md5s.add(recordedMd5);
        }
        uploads.get(box).remove(uploadId);
        byte[] full = out.toByteArray();
        int tag = parts.size() == 1 ? partCrcs.getInt(0) : Crc32c.of(partCrcs.array());
        ObjectEtag etag = md5s.contains(null) ? null : ObjectEtag.multipart(md5s);
        box(box).put(key, new Obj(full, upload.contentType, upload.meta, tag,
                System.currentTimeMillis(), parts.size(), etag, upload.headers));
        setTags(box, key, upload.tags);
        return headCandy(box, key);
    }

    @Override
    public void abortMultipartUpload(String box, String key, String uploadId) {
        if (uploads.containsKey(box)) {
            uploads.get(box).remove(uploadId);
        }
    }

    @Override
    public MultipartListing listMultipartUploads(String box, String prefix, String keyMarker,
                                                 String uploadIdMarker, int maxUploads) {
        box(box);
        List<UploadEntry> matching = new ArrayList<>();
        for (Map.Entry<String, PendingUpload> e
                : uploads.getOrDefault(box, new LinkedHashMap<>()).entrySet()) {
            String key = e.getValue().key;
            if (prefix != null && !prefix.isEmpty() && !key.startsWith(prefix)) {
                continue;
            }
            if (keyMarker != null && (CandyKey.compareUtf8(key, keyMarker) < 0 || (key.equals(keyMarker)
                    && (uploadIdMarker == null || e.getKey().compareTo(uploadIdMarker) <= 0)))) {
                continue;
            }
            matching.add(new UploadEntry(e.getKey(), key, e.getValue().createdAtMillis));
        }
        matching.sort(java.util.Comparator.comparing(UploadEntry::key, CandyKey::compareUtf8)
                .thenComparing(UploadEntry::uploadId));
        int limit = maxUploads <= 0 ? 1000 : maxUploads;
        List<UploadEntry> rows = new ArrayList<>(matching.subList(0, Math.min(limit, matching.size())));
        String nextKey = null;
        String nextUpl = null;
        if (matching.size() > limit) {
            nextKey = rows.get(rows.size() - 1).key();
            nextUpl = rows.get(rows.size() - 1).uploadId();
        }
        return new MultipartListing(rows, nextKey, nextUpl);
    }

    @Override
    public PartListing listParts(String box, String key, String uploadId, int partNumberMarker,
                                 int maxParts) {
        PendingUpload upload = upload(box, uploadId);
        List<PartUploadInfo> rows = new ArrayList<>();
        int limit = maxParts <= 0 ? 1000 : maxParts;
        int next = 0;
        for (Map.Entry<Integer, byte[]> e : upload.parts.entrySet()) {
            if (e.getKey() <= partNumberMarker) {
                continue;
            }
            if (rows.size() == limit) {
                next = e.getKey() - 1;
                break;
            }
            rows.add(new PartUploadInfo(e.getKey(), Crc32c.of(e.getValue()), e.getValue().length,
                    upload.partMd5s.get(e.getKey())));
        }
        return new PartListing(rows, next);
    }

    private PendingUpload upload(String box, String uploadId) {
        box(box);
        Map<String, PendingUpload> ups = uploads.get(box);
        PendingUpload u = ups == null ? null : ups.get(uploadId);
        if (u == null) {
            throw new CandyNotFoundException(box, uploadId);
        }
        return u;
    }

    private TreeMap<String, Obj> box(String box) {
        TreeMap<String, Obj> b = boxes.get(box);
        if (b == null) {
            throw new BoxNotFoundException(box);
        }
        return b;
    }

    private Obj obj(String box, String key) {
        Obj o = box(box).get(key);
        if (o == null) {
            throw new CandyNotFoundException(box, key);
        }
        return o;
    }
}
