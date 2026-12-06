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
package me.predatorray.candybox.lsm.manifest;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.serial.BinaryReader;
import me.predatorray.candybox.common.serial.BinaryWriter;
import me.predatorray.candybox.lsm.sstable.KeySpan;
import me.predatorray.candybox.lsm.sstable.SSTableMeta;

/**
 * Versioned binary codec for {@link ManifestEdit} records (one per manifest ledger entry) and the
 * {@link SSTableMeta} they contain.
 *
 * <p><b>v2 layout</b> adds the multipart-upload tracking fields ({@code addedUploads},
 * {@code upsertParts}, {@code removedUploads}) at the end of the v1 record. <b>v3 layout</b> appends
 * the cross-partition rename-intent fields ({@code addedRenameIntents}, {@code removedRenameIntents}).
 * A v2 record (no rename-intent fields) still reads back as an edit with empty intent sets.
 * <b>v4 layout</b> appends the optional high-water {@code maxHlc}; v2/v3 records read back with
 * {@link Hlc#MIN}. <b>v5 layout</b> adds each table's optional range-tombstone span and oldest point
 * HLC; v2–v4 tables read back without either. <b>v6 layout</b> appends the pending-delete ledgers
 * ({@code addedPendingDeletes} as id/since-millis pairs, {@code removedPendingDeletes}); v2–v5 records
 * read back with neither. <b>v7</b> appends destination rename receipts. <b>v8</b> appends each
 * multipart part's optional MD5 ({@code bool present [+ bytes md5]}) to its part record, in both
 * {@code addedUploads} and {@code upsertParts}; v2–v7 parts read back without one, so a part
 * uploaded before the upgrade keeps a CRC-derived ETag. <b>v9</b> adds each added upload's standard
 * object headers ({@link ObjectHeaders} encoding) after its user metadata; v2–v8 uploads read back
 * without any. An edit is written as v9 only when one of its added uploads carries headers, and as
 * v8 otherwise, so binaries that predate v9 keep reading every manifest that has no such upload
 * (see {@link #versionFor}). <b>v10</b> adds, after those headers, each added upload's object tag set
 * ({@link ObjectTags} encoding, {@code x-amz-tagging} on CreateMultipartUpload); v2–v9 uploads read
 * back without tags. An edit is written as v10 only when one of its added uploads carries tags.
 * Older v1 records cannot be read back; this is
 * acceptable because the project has no production data to migrate.
 */
public final class ManifestSerializer {

    public static final byte FORMAT_VERSION = 10;

    /** The version written for an edit with an added upload carrying headers but no tags. */
    static final byte HEADERS_VERSION = 9;

    /** The version written for an edit none of whose added uploads carries object headers. */
    static final byte HEADERLESS_VERSION = 8;

    private ManifestSerializer() {
    }

    public static byte[] serialize(ManifestEdit edit) {
        BinaryWriter w = new BinaryWriter(128);
        int version = versionFor(edit);
        w.writeByte(version);

        w.writeVarInt(edit.addedTables().size());
        for (SSTableMeta t : edit.addedTables()) {
            writeTable(w, t);
        }
        writeLongSet(w, edit.removedTableLedgerIds());
        writeLongSet(w, edit.addedSyrups());
        writeLongSet(w, edit.removedSyrups());

        if (edit.newWalLedgerId() == null) {
            w.writeBoolean(false);
        } else {
            w.writeBoolean(true);
            w.writeVarLong(edit.newWalLedgerId());
        }
        w.writeVarLong(edit.ownerFencingToken());

        // ---- multipart (v2) ------------------------------------------------------------------
        w.writeVarInt(edit.addedUploads().size());
        for (MultipartUploadState u : edit.addedUploads()) {
            writeUpload(w, u, version);
        }
        w.writeVarInt(edit.upsertParts().size());
        for (ManifestEdit.PartUpsert pu : edit.upsertParts()) {
            w.writeString(pu.uploadId());
            w.writeVarInt(pu.partNumber());
            writePart(w, pu.part());
        }
        w.writeVarInt(edit.removedUploads().size());
        for (String id : edit.removedUploads()) {
            w.writeString(id);
        }

        // ---- cross-partition rename intents (v3) ---------------------------------------------
        w.writeVarInt(edit.addedRenameIntents().size());
        for (RenameIntent intent : edit.addedRenameIntents()) {
            writeRenameIntent(w, intent);
        }
        w.writeVarInt(edit.removedRenameIntents().size());
        for (String token : edit.removedRenameIntents()) {
            w.writeString(token);
        }

        // ---- high-water HLC (v4) -------------------------------------------------------------
        if (edit.maxHlc().equals(Hlc.MIN)) {
            w.writeBoolean(false);
        } else {
            w.writeBoolean(true);
            writeHlc(w, edit.maxHlc());
        }

        // ---- pending deletes (v6) ------------------------------------------------------------
        w.writeVarInt(edit.addedPendingDeletes().size());
        for (Map.Entry<Long, Long> e : edit.addedPendingDeletes().entrySet()) {
            w.writeVarLong(e.getKey());
            w.writeVarLong(Math.max(0, e.getValue()));
        }
        writeLongSet(w, edit.removedPendingDeletes());
        w.writeVarInt(edit.addedRenameReceipts().size());
        for (RenameReceipt receipt : edit.addedRenameReceipts()) { w.writeBytes(receipt.serialize()); }
        w.writeVarInt(edit.removedRenameReceipts().size());
        for (String token : edit.removedRenameReceipts()) { w.writeString(token); }
        return w.toByteArray();
    }

    public static ManifestEdit deserialize(byte[] data) {
        BinaryReader r = new BinaryReader(data);
        int version = r.readByte();
        if (version < 2 || version > FORMAT_VERSION) {
            throw new SerializationException("Unsupported ManifestEdit version: " + version);
        }
        int tableCount = r.readVarInt();
        List<SSTableMeta> tables = new ArrayList<>(tableCount);
        for (int i = 0; i < tableCount; i++) {
            tables.add(readTable(r, version));
        }
        Set<Long> removedTables = readLongSet(r);
        Set<Long> addedSyrups = readLongSet(r);
        Set<Long> removedSyrups = readLongSet(r);
        Long newWal = r.readBoolean() ? r.readVarLong() : null;
        long ownerFencingToken = r.readVarLong();

        int uploadCount = r.readVarInt();
        List<MultipartUploadState> addedUploads = new ArrayList<>(uploadCount);
        for (int i = 0; i < uploadCount; i++) {
            addedUploads.add(readUpload(r, version));
        }
        int upsertCount = r.readVarInt();
        List<ManifestEdit.PartUpsert> upserts = new ArrayList<>(upsertCount);
        for (int i = 0; i < upsertCount; i++) {
            String uploadId = r.readString();
            int partNumber = r.readVarInt();
            Part part = readPart(r, version);
            upserts.add(new ManifestEdit.PartUpsert(uploadId, partNumber, part));
        }
        int removedUploadCount = r.readVarInt();
        Set<String> removedUploads = new LinkedHashSet<>(Math.max(4, removedUploadCount * 2));
        for (int i = 0; i < removedUploadCount; i++) {
            removedUploads.add(r.readString());
        }

        List<RenameIntent> addedIntents = new ArrayList<>();
        Set<String> removedIntents = new LinkedHashSet<>();
        if (version >= 3) {
            int addedIntentCount = r.readVarInt();
            for (int i = 0; i < addedIntentCount; i++) {
                addedIntents.add(readRenameIntent(r));
            }
            int removedIntentCount = r.readVarInt();
            for (int i = 0; i < removedIntentCount; i++) {
                removedIntents.add(r.readString());
            }
        }

        Hlc maxHlc = version >= 4 && r.readBoolean() ? readHlc(r) : Hlc.MIN;

        Map<Long, Long> addedPendingDeletes = new LinkedHashMap<>();
        Set<Long> removedPendingDeletes = Set.of();
        if (version >= 6) {
            int pendingCount = r.readVarInt();
            for (int i = 0; i < pendingCount; i++) {
                addedPendingDeletes.put(r.readVarLong(), r.readVarLong());
            }
            removedPendingDeletes = readLongSet(r);
        }

        List<RenameReceipt> receipts = new ArrayList<>();
        Set<String> removedReceipts = new LinkedHashSet<>();
        if (version >= 7) {
            int count = r.readVarInt();
            if (count < 0 || count > r.remaining()) { throw new SerializationException("Invalid receipt count"); }
            for (int i = 0; i < count; i++) { receipts.add(RenameReceipt.deserialize(r.readBytes())); }
            count = r.readVarInt();
            if (count < 0 || count > r.remaining()) { throw new SerializationException("Invalid receipt removal count"); }
            for (int i = 0; i < count; i++) { removedReceipts.add(r.readString()); }
        }
        return new ManifestEdit(tables, removedTables, addedSyrups, removedSyrups, newWal,
                addedUploads, upserts, removedUploads, addedIntents, removedIntents,
                addedPendingDeletes, removedPendingDeletes, maxHlc, ownerFencingToken, receipts, removedReceipts);
    }

    private static void writeHlc(BinaryWriter w, Hlc hlc) {
        w.writeVarLong(hlc.physicalMillis());
        w.writeVarInt(hlc.logicalCounter());
        w.writeInt(hlc.nodeId());
    }

    private static Hlc readHlc(BinaryReader r) {
        return new Hlc(r.readVarLong(), r.readVarInt(), r.readInt());
    }

    private static void writeRenameIntent(BinaryWriter w, RenameIntent intent) {
        w.writeString(intent.token());
        w.writeString(intent.srcKey());
        writeHlc(w, intent.srcHlc());
        w.writeString(intent.dstKey());
        w.writeVarInt(intent.dstPartition());
        w.writeVarLong(Math.max(0, intent.createdAtMillis()));
    }

    private static RenameIntent readRenameIntent(BinaryReader r) {
        String token = r.readString();
        String srcKey = r.readString();
        Hlc srcHlc = readHlc(r);
        String dstKey = r.readString();
        int dstPartition = r.readVarInt();
        long createdAtMillis = r.readVarLong();
        return new RenameIntent(token, srcKey, srcHlc, dstKey, dstPartition, createdAtMillis);
    }

    private static void writeTable(BinaryWriter w, SSTableMeta t) {
        w.writeVarLong(t.ledgerId());
        w.writeVarInt(t.level());
        w.writeBytes(t.minKey().utf8Bytes());
        w.writeBytes(t.maxKey().utf8Bytes());
        w.writeVarLong(t.entryCount());
        w.writeVarLong(t.sizeBytes());
        writeLongSet(w, t.referencedSyrups());
        KeySpan span = t.rangeTombstoneSpan();
        w.writeBoolean(span != null);
        if (span != null) {
            writeOptionalKey(w, span.start());
            writeOptionalKey(w, span.end());
            w.writeBoolean(span.endInclusive());
        }
        w.writeBoolean(t.minPointHlc() != null);
        if (t.minPointHlc() != null) {
            writeHlc(w, t.minPointHlc());
        }
    }

    private static void writeOptionalKey(BinaryWriter w, CandyKey key) {
        w.writeBoolean(key != null);
        if (key != null) {
            w.writeBytes(key.utf8Bytes());
        }
    }

    private static CandyKey readOptionalKey(BinaryReader r) {
        return r.readBoolean() ? CandyKey.ofUtf8(r.readBytes()) : null;
    }

    private static SSTableMeta readTable(BinaryReader r, int version) {
        long ledgerId = r.readVarLong();
        int level = r.readVarInt();
        CandyKey minKey = CandyKey.ofUtf8(r.readBytes());
        CandyKey maxKey = CandyKey.ofUtf8(r.readBytes());
        long entryCount = r.readVarLong();
        long sizeBytes = r.readVarLong();
        Set<Long> referencedSyrups = readLongSet(r);
        KeySpan span = null;
        Hlc minPointHlc = null;
        if (version >= 5) {
            if (r.readBoolean()) {
                CandyKey start = readOptionalKey(r);
                CandyKey end = readOptionalKey(r);
                span = new KeySpan(start, end, r.readBoolean());
            }
            minPointHlc = r.readBoolean() ? readHlc(r) : null;
        }
        return new SSTableMeta(ledgerId, level, minKey, maxKey, entryCount, sizeBytes, referencedSyrups,
                span, minPointHlc);
    }

    /**
     * The version {@link #serialize} writes: {@link #FORMAT_VERSION} if an added upload carries
     * object tags, {@link #HEADERS_VERSION} if one carries object headers (but none tags), else {@link #HEADERLESS_VERSION}, byte-identical to what the previous release
     * wrote for the same edit.
     */
    static int versionFor(ManifestEdit edit) {
        int version = HEADERLESS_VERSION;
        for (MultipartUploadState u : edit.addedUploads()) {
            if (!u.tags().isEmpty()) {
                return FORMAT_VERSION;
            }
            if (!u.headers().isEmpty()) {
                version = HEADERS_VERSION;
            }
        }
        return version;
    }

    private static void writeUpload(BinaryWriter w, MultipartUploadState u, int version) {
        w.writeString(u.uploadId());
        w.writeString(u.key());
        if (u.contentType() == null) {
            w.writeBoolean(false);
        } else {
            w.writeBoolean(true);
            w.writeString(u.contentType());
        }
        Map<String, String> md = u.userMetadata();
        w.writeVarInt(md.size());
        for (Map.Entry<String, String> e : md.entrySet()) {
            w.writeString(e.getKey());
            w.writeString(e.getValue());
        }
        if (version >= 9) {
            u.headers().writeTo(w);
        }
        if (version >= 10) {
            u.tags().writeTo(w);
        }
        w.writeVarLong(Math.max(0, u.createdAtMillis()));
        // The recorded parts (so the upload survives handover with its already-uploaded parts intact).
        Map<Integer, Part> parts = u.parts();
        w.writeVarInt(parts.size());
        for (Map.Entry<Integer, Part> e : parts.entrySet()) {
            w.writeVarInt(e.getKey());
            writePart(w, e.getValue());
        }
    }

    private static MultipartUploadState readUpload(BinaryReader r, int version) {
        String uploadId = r.readString();
        String key = r.readString();
        String contentType = r.readBoolean() ? r.readString() : null;
        int mdCount = r.readVarInt();
        Map<String, String> md = new LinkedHashMap<>(Math.max(4, mdCount * 2));
        for (int i = 0; i < mdCount; i++) {
            String k = r.readString();
            String v = r.readString();
            md.put(k, v);
        }
        ObjectHeaders headers = version >= 9 ? ObjectHeaders.readFrom(r) : ObjectHeaders.EMPTY;
        ObjectTags tags = version >= 10 ? ObjectTags.readFrom(r) : ObjectTags.EMPTY;
        long createdAtMillis = r.readVarLong();
        int partCount = r.readVarInt();
        Map<Integer, Part> parts = new LinkedHashMap<>(Math.max(4, partCount * 2));
        for (int i = 0; i < partCount; i++) {
            int partNumber = r.readVarInt();
            Part part = readPart(r, version);
            parts.put(partNumber, part);
        }
        return new MultipartUploadState(uploadId, key, contentType, md, headers, tags,
                createdAtMillis, parts);
    }

    /** Encodes one {@link Part} in the same shape used inside the {@link CandyLocator} v2 record. */
    static void writePart(BinaryWriter w, Part p) {
        w.writeVarLong(p.partLength());
        w.writeVarInt(p.chunkSize());
        w.writeInt(p.crc32c());
        List<SegmentRef> segs = p.segments();
        w.writeVarInt(segs.size());
        for (SegmentRef s : segs) {
            w.writeVarLong(s.syrupId());
            w.writeVarLong(s.firstEntryId());
            w.writeVarLong(s.lastEntryId());
        }
        // v8: the part's MD5, the basis of its S3 ETag.
        w.writeBoolean(p.md5Hex() != null);
        if (p.md5Hex() != null) {
            w.writeBytes(ObjectEtag.fromHex(p.md5Hex()));
        }
    }

    static Part readPart(BinaryReader r, int version) {
        long partLength = r.readVarLong();
        int chunkSize = r.readVarInt();
        int crc32c = r.readInt();
        int segCount = r.readVarInt();
        List<SegmentRef> segments = new ArrayList<>(segCount);
        for (int i = 0; i < segCount; i++) {
            segments.add(new SegmentRef(r.readVarLong(), r.readVarLong(), r.readVarLong()));
        }
        String md5Hex = null;
        if (version >= 8 && r.readBoolean()) {
            byte[] md5 = r.readBytes();
            if (md5.length != ObjectEtag.MD5_BYTES) {
                throw new SerializationException("Part MD5 has " + md5.length + " bytes, expected "
                        + ObjectEtag.MD5_BYTES);
            }
            md5Hex = ObjectEtag.toHex(md5);
        }
        return new Part(partLength, chunkSize, crc32c, segments, md5Hex);
    }

    private static void writeLongSet(BinaryWriter w, Set<Long> set) {
        w.writeVarInt(set.size());
        for (long v : set) {
            w.writeVarLong(v);
        }
    }

    private static Set<Long> readLongSet(BinaryReader r) {
        int count = r.readVarInt();
        Set<Long> set = new LinkedHashSet<>(Math.max(4, count * 2));
        for (int i = 0; i < count; i++) {
            set.add(r.readVarLong());
        }
        return set;
    }
}
