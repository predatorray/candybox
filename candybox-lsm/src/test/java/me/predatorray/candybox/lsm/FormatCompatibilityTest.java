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
package me.predatorray.candybox.lsm;

import static me.predatorray.candybox.lsm.TestData.hlc;
import static me.predatorray.candybox.lsm.TestData.putMutation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import me.predatorray.candybox.bookkeeper.LedgerConfig;
import me.predatorray.candybox.bookkeeper.LedgerEntry;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.Mutation;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.config.LedgerRole;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.serial.BinaryWriter;
import me.predatorray.candybox.lsm.manifest.ManifestEdit;
import me.predatorray.candybox.lsm.manifest.ManifestSerializer;
import me.predatorray.candybox.lsm.manifest.MultipartUploadState;
import me.predatorray.candybox.lsm.sstable.SSTableReader;
import me.predatorray.candybox.lsm.sstable.SSTableWriter;
import me.predatorray.candybox.lsm.wal.WalEntry;
import me.predatorray.candybox.lsm.wal.WalEntrySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class FormatCompatibilityTest {

    private final InMemoryLedgerStore store = new InMemoryLedgerStore();
    private final LedgerConfig config = LedgerConfig.forRole(LedgerRole.SSTABLE);

    private static List<Mutation> mutations() {
        return IntStream.range(0, 20)
                .mapToObj(i -> putMutation(String.format("key-%03d", i), hlc(i + 1, 0, 1)))
                .toList();
    }

    @Test
    void readsV1SstableThroughPointLookupsAndFullScan() {
        long ledgerId = copyTableWithFooter(footer -> {
            // serializeFooter ends with the v2 range-del presence flag; no tombstones means false.
            assertThat(footer[4]).isEqualTo((byte) 2);
            assertThat(footer[footer.length - 1]).isZero();
            byte[] v1 = Arrays.copyOf(footer, footer.length - 1);
            v1[4] = 1;
            return v1;
        });

        try (SSTableReader reader = new SSTableReader(store, ledgerId)) {
            for (Mutation mutation : mutations()) {
                assertThat(reader.get(mutation.key())).contains(mutation.locator());
            }
            List<Mutation> scanned = new ArrayList<>();
            reader.scan(null).forEachRemaining(scanned::add);
            assertThat(scanned).containsExactlyElementsOf(mutations());
            assertThat(reader.rangeTombstones()).isEmpty();
        }
    }

    @Test
    void rejectsBadSstableFooterMagic() {
        long ledgerId = copyTableWithFooter(footer -> {
            footer[0] ^= 1;
            return footer;
        });
        assertThatThrownBy(() -> new SSTableReader(store, ledgerId))
                .isInstanceOf(SerializationException.class)
                .hasMessageContaining("footer magic")
                .hasMessageContaining("ledger " + ledgerId);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 3})
    void rejectsUnknownSstableVersion(int version) {
        long ledgerId = copyTableWithFooter(footer -> {
            footer[4] = (byte) version;
            return footer;
        });
        assertThatThrownBy(() -> new SSTableReader(store, ledgerId))
                .isInstanceOf(SerializationException.class)
                .hasMessage("Unsupported SSTable format version " + version);
    }

    private long copyTableWithFooter(UnaryOperator<byte[]> changeFooter) {
        long originalId = new SSTableWriter(store, 10, 256)
                .write(config, 0, mutations().iterator()).ledgerId();
        try (var original = store.openLedger(originalId);
             var copy = store.createLedger(config)) {
            List<LedgerEntry> entries = original.readRange(0, original.lastAddConfirmed());
            // Copy every earlier entry unchanged so data/index/bloom entry ids remain valid.
            for (int i = 0; i < entries.size() - 1; i++) {
                copy.append(entries.get(i).data());
            }
            byte[] footer = entries.get(entries.size() - 1).data().clone();
            copy.append(changeFooter.apply(footer));
            return copy.ledgerId();
        }
    }

    @Test
    void readsV2ManifestWithoutNewerOptionalFields() {
        Part part = new Part(25, 1024, 1234, List.of(new SegmentRef(80, 0, 1)));
        MultipartUploadState upload = new MultipartUploadState("upload-1", "object-key",
                "text/plain", Map.of("source", "legacy"), 12345, Map.of(1, part));
        // Zero tables avoids the v5-only fields embedded in each current table record.
        ManifestEdit edit = ManifestEdit.builder()
                .newWalLedgerId(300L).ownerFencingToken(400L)
                .addedUploads(List.of(upload))
                .addPartUpsert(upload.uploadId(), 2, part)
                .removedUploads(Set.of("completed-upload"))
                .build();
        // Drop each part's v8 MD5 flag, so the parts take their pre-v8 shape.
        byte[] current = withoutPartMd5Flags(ManifestSerializer.serialize(edit), part);
        // Remove two v6 pending-delete counts, the v4 maxHlc flag, then two v3 intent counts.
        assertThat(Arrays.copyOfRange(current, current.length - 5, current.length))
                .containsExactly(0, 0, 0, 0, 0);
        byte[] v2 = Arrays.copyOf(current, current.length - 5);
        v2[0] = 2;

        ManifestEdit decoded = ManifestSerializer.deserialize(v2);
        assertThat(decoded.newWalLedgerId()).isEqualTo(edit.newWalLedgerId());
        assertThat(decoded.ownerFencingToken()).isEqualTo(edit.ownerFencingToken());
        assertThat(decoded.addedUploads()).containsExactly(upload);
        assertThat(decoded.upsertParts()).containsExactlyElementsOf(edit.upsertParts());
        assertThat(decoded.removedUploads()).containsExactlyElementsOf(edit.removedUploads());
        assertThat(decoded.addedRenameIntents()).isEmpty();
        assertThat(decoded.removedRenameIntents()).isEmpty();
        assertThat(decoded.maxHlc()).isEqualTo(Hlc.MIN);
        assertThat(decoded.addedPendingDeletes()).isEmpty();
        assertThat(decoded.removedPendingDeletes()).isEmpty();
    }

    @Test
    void readsV7ManifestPartsWithoutMd5AndRoundTripsV8PartMd5() {
        Part legacy = new Part(25, 1024, 1234, List.of(new SegmentRef(80, 0, 1)));
        MultipartUploadState upload = new MultipartUploadState("upload-1", "object-key",
                null, Map.of(), 12345, Map.of(1, legacy));
        ManifestEdit edit = ManifestEdit.builder()
                .addedUploads(List.of(upload))
                .addPartUpsert(upload.uploadId(), 2, legacy)
                .build();
        byte[] v7 = withoutPartMd5Flags(ManifestSerializer.serialize(edit), legacy);
        v7[0] = 7;
        ManifestEdit decoded = ManifestSerializer.deserialize(v7);
        assertThat(decoded.addedUploads()).containsExactly(upload);
        assertThat(decoded.addedUploads().get(0).parts().get(1).md5Hex()).isNull();
        assertThat(decoded.upsertParts().get(0).part()).isEqualTo(legacy);

        Part withMd5 = new Part(25, 1024, 1234, List.of(new SegmentRef(80, 0, 1)),
                "0123456789abcdef0123456789ABCDEF");
        ManifestEdit current = ManifestEdit.builder()
                .addedUploads(List.of(new MultipartUploadState("upload-2", "k", null, Map.of(), 1,
                        Map.of(3, withMd5))))
                .addPartUpsert("upload-2", 4, withMd5)
                .build();
        ManifestEdit roundTripped = ManifestSerializer.deserialize(ManifestSerializer.serialize(current));
        assertThat(roundTripped.addedUploads().get(0).parts().get(3).md5Hex())
                .isEqualTo("0123456789abcdef0123456789abcdef");
        assertThat(roundTripped.upsertParts().get(0).part()).isEqualTo(withMd5);
    }

    @Test
    void writesV9OnlyForEditsWhoseAddedUploadsCarryObjectHeaders() {
        Part part = new Part(25, 1024, 1234, List.of(new SegmentRef(80, 0, 1)));
        MultipartUploadState plain = new MultipartUploadState("upload-1", "k", "text/plain",
                Map.of("a", "1"), 12345, Map.of(1, part));
        // No headers anywhere: the edit stays v8, readable by binaries that predate v9.
        byte[] v8 = ManifestSerializer.serialize(ManifestEdit.builder()
                .addedUploads(List.of(plain)).build());
        assertThat(v8[0]).isEqualTo((byte) 8);
        assertThat(ManifestSerializer.deserialize(v8).addedUploads()).containsExactly(plain);

        ObjectHeaders headers = new ObjectHeaders(Map.of(ObjectHeaders.CONTENT_LANGUAGE, "en-US",
                ObjectHeaders.CACHE_CONTROL, "no-store"));
        MultipartUploadState withHeaders = new MultipartUploadState("upload-2", "k2", null,
                Map.of(), headers, 1, Map.of(1, part));
        ManifestEdit edit = ManifestEdit.builder().addedUploads(List.of(plain, withHeaders)).build();
        byte[] v9 = ManifestSerializer.serialize(edit);
        assertThat(v9[0]).isEqualTo((byte) 9);
        ManifestEdit decoded = ManifestSerializer.deserialize(v9);
        assertThat(decoded.addedUploads()).containsExactly(plain, withHeaders);
        assertThat(decoded.addedUploads().get(1).headers()).isEqualTo(headers);
    }

    @Test
    void writesV10OnlyForEditsWhoseAddedUploadsCarryObjectTags() {
        Part part = new Part(25, 1024, 1234, List.of(new SegmentRef(80, 0, 1)));
        ObjectHeaders headers = new ObjectHeaders(Map.of(ObjectHeaders.CACHE_CONTROL, "no-store"));
        MultipartUploadState withHeaders = new MultipartUploadState("upload-1", "k", null,
                Map.of(), headers, 1, Map.of(1, part));
        ObjectTags tags = new ObjectTags(Map.of("project", "candy", "empty", ""));
        MultipartUploadState withTags = new MultipartUploadState("upload-2", "k2", "text/plain",
                Map.of("a", "1"), ObjectHeaders.EMPTY, tags, 7, Map.of(1, part));

        // Headers but no tags: still v9, so a binary that knows v9 but predates tags reads it.
        byte[] v9 = ManifestSerializer.serialize(ManifestEdit.builder()
                .addedUploads(List.of(withHeaders)).build());
        assertThat(v9[0]).isEqualTo((byte) 9);

        byte[] v10 = ManifestSerializer.serialize(ManifestEdit.builder()
                .addedUploads(List.of(withHeaders, withTags)).build());
        assertThat(v10[0]).isEqualTo(ManifestSerializer.FORMAT_VERSION).isEqualTo((byte) 10);
        ManifestEdit decoded = ManifestSerializer.deserialize(v10);
        assertThat(decoded.addedUploads()).containsExactly(withHeaders, withTags);
        assertThat(decoded.addedUploads().get(1).tags()).isEqualTo(tags);
        assertThat(decoded.addedUploads().get(0).tags().isEmpty()).isTrue();
        // A part re-upload keeps the upload's tags (withPart copies every field).
        assertThat(withTags.withPart(2, part).tags()).isEqualTo(tags);
    }

    /** Removes the v8 "no MD5" flag byte that follows each encoding of {@code part}. */
    private static byte[] withoutPartMd5Flags(byte[] encoded, Part part) {
        BinaryWriter w = new BinaryWriter();
        w.writeVarLong(part.partLength()).writeVarInt(part.chunkSize()).writeInt(part.crc32c())
                .writeVarInt(part.segments().size());
        for (SegmentRef seg : part.segments()) {
            w.writeVarLong(seg.syrupId()).writeVarLong(seg.firstEntryId()).writeVarLong(seg.lastEntryId());
        }
        byte[] pattern = w.toByteArray();
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        int removed = 0;
        for (int i = 0; i < encoded.length; i++) {
            out.write(encoded[i]);
            int start = i + 1 - pattern.length;
            if (start >= 0 && i + 1 < encoded.length && encoded[i + 1] == 0
                    && Arrays.equals(encoded, start, i + 1, pattern, 0, pattern.length)) {
                i++; // skip the flag
                removed++;
            }
        }
        assertThat(removed).as("part encodings found").isEqualTo(2);
        return out.toByteArray();
    }

    static IntStream unsupportedManifestVersions() {
        return IntStream.of(0, 1, ManifestSerializer.FORMAT_VERSION + 1);
    }

    @ParameterizedTest
    @MethodSource("unsupportedManifestVersions")
    void rejectsUnknownManifestVersion(int version) {
        byte[] encoded = ManifestSerializer.serialize(ManifestEdit.builder().newWalLedgerId(5L).build());
        encoded[0] = (byte) version;
        assertThatThrownBy(() -> ManifestSerializer.deserialize(encoded))
                .isInstanceOf(SerializationException.class)
                .hasMessage("Unsupported ManifestEdit version: " + version);
    }

    @Test
    void rejectsUnknownWalEntryKind() {
        byte[] encoded = WalEntrySerializer.serialize(WalEntry.of(putMutation("key", hlc(1, 0, 1))));
        encoded[0] = 0x7f;
        assertThatThrownBy(() -> WalEntrySerializer.deserialize(encoded))
                .isInstanceOf(SerializationException.class)
                .hasMessage("Unknown WAL entry kind: 127");
    }
}
