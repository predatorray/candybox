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
package me.predatorray.candybox.common.serial;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.LocatorExtension;
import me.predatorray.candybox.common.LocatorType;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.exception.SerializationException;
import org.junit.jupiter.api.Test;

/** Locator format v4: the stored ETag extension field, and v3 compatibility. */
class CandyLocatorEtagFormatTest {

    private static final String MD5 = "900150983cd24fb0d6963f7d28e17f72";

    private static CandyLocator locator(ObjectEtag etag) {
        Part p1 = new Part(5, 1024, 0xaaaaaaaa, List.of(new SegmentRef(20, 0, 0)));
        Part p2 = new Part(3, 1024, 0xbbbbbbbb, List.of(new SegmentRef(21, 0, 0)));
        return new CandyLocator(new Hlc(42, 7, 1), LocatorType.PUT, "text/plain", Map.of("a", "b"),
                1000L, List.of(p1, p2), new ObjectAcl("User:alice", List.of()), etag);
    }

    @Test
    void roundTripsSingleAndMultipartEtags() {
        for (ObjectEtag etag : List.of(new ObjectEtag(MD5, 0), new ObjectEtag(MD5, 2))) {
            CandyLocator original = locator(etag);
            byte[] encoded = CandyLocatorSerializer.serialize(original);
            assertThat(encoded[0]).isEqualTo((byte) 4);
            CandyLocator decoded = CandyLocatorSerializer.deserialize(encoded);
            assertThat(decoded).isEqualTo(original);
            assertThat(decoded.etag()).isEqualTo(etag);
        }
    }

    @Test
    void readsAV3LocatorAsOneWithoutAStoredEtag() {
        CandyLocator legacy = locator(null);
        byte[] v4 = CandyLocatorSerializer.serialize(legacy);
        // v3 is the v4 record without the trailing extension-field count (0 here).
        assertThat(v4[v4.length - 1]).isZero();
        byte[] v3 = Arrays.copyOf(v4, v4.length - 1);
        v3[0] = 3;
        CandyLocator decoded = CandyLocatorSerializer.deserialize(v3);
        assertThat(decoded).isEqualTo(legacy);
        assertThat(decoded.etag()).isNull();
        assertThat(decoded.etagCrc32c()).isEqualTo(legacy.etagCrc32c());
    }

    @Test
    void rejectsUnknownVersionsTagsAndMalformedFields() {
        byte[] valid = CandyLocatorSerializer.serialize(locator(new ObjectEtag(MD5, 2)));
        // [count=1][tag=1][len=18][len=16][16 digest bytes][multipartCount=2]
        int tagAt = valid.length - 20;
        assertThat(valid[tagAt - 1]).isEqualTo((byte) 1);
        assertThat(valid[tagAt]).isEqualTo((byte) CandyLocatorSerializer.TAG_ETAG);

        for (int version : new int[] {2, 5}) {
            byte[] bad = valid.clone();
            bad[0] = (byte) version;
            assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(bad))
                    .isInstanceOf(SerializationException.class)
                    .hasMessageContaining("Unsupported CandyLocator format version");
        }

        // The ETag field marked critical is not the (non-critical) ETag this reader knows.
        byte[] unknownCritical = valid.clone();
        unknownCritical[tagAt] = (byte) (0x80 | 9);
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(unknownCritical))
                .isInstanceOf(SerializationException.class).hasMessageContaining("critical");
        byte[] criticalEtag = valid.clone();
        criticalEtag[tagAt] = (byte) (0x80 | CandyLocatorSerializer.TAG_ETAG);
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(criticalEtag))
                .isInstanceOf(SerializationException.class).hasMessageContaining("critical");

        // A multipart ETag must name the locator's part count (2 here).
        byte[] wrongCount = valid.clone();
        assertThat(wrongCount[wrongCount.length - 1]).isEqualTo((byte) 2);
        wrongCount[wrongCount.length - 1] = 3;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(wrongCount))
                .isInstanceOf(SerializationException.class).hasMessageContaining("part count");

        byte[] shortDigest = valid.clone();
        shortDigest[tagAt + 2] = 15;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(shortDigest))
                .isInstanceOf(SerializationException.class);

        byte[] hugeCount = valid.clone();
        hugeCount[tagAt - 1] = 0x7f;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(hugeCount))
                .isInstanceOf(SerializationException.class);

        // Two ETag fields: the second tag is not ascending.
        byte[] field = Arrays.copyOfRange(valid, tagAt, valid.length);
        byte[] repeated = Arrays.copyOf(valid, valid.length + field.length);
        System.arraycopy(field, 0, repeated, valid.length, field.length);
        repeated[tagAt - 1] = 2;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(repeated))
                .isInstanceOf(SerializationException.class).hasMessageContaining("ascending");
    }

    @Test
    void unknownNonCriticalFieldsArePreservedThroughDecodeRewriteAndEncode() {
        // A newer v4 writer added field 9 (say, a stored checksum) that this reader does not know.
        LocatorExtension checksum = new LocatorExtension(9, new byte[] {1, 2, 3});
        CandyLocator newer = new CandyLocator(new Hlc(42, 7, 1), LocatorType.PUT, null, Map.of(),
                1000L, List.of(new Part(5, 1024, 1, List.of(new SegmentRef(20, 0, 0)))),
                ObjectAcl.NONE, new ObjectEtag(MD5, 0), ObjectHeaders.EMPTY,
                List.of(checksum));
        byte[] encoded = CandyLocatorSerializer.serialize(newer);
        CandyLocator decoded = CandyLocatorSerializer.deserialize(encoded);
        assertThat(decoded.extensions()).containsExactly(checksum);
        assertThat(decoded.etag()).isEqualTo(new ObjectEtag(MD5, 0));
        // A metadata-only rewrite writes the unknown field back unchanged, in field order.
        CandyLocator rewritten = decoded.withAcl(new Hlc(43, 0, 1), new ObjectAcl("User:bob", List.of()));
        CandyLocator reread = CandyLocatorSerializer.deserialize(
                CandyLocatorSerializer.serialize(rewritten));
        assertThat(reread.extensions()).containsExactly(checksum);
        assertThat(reread.acl().owner()).isEqualTo("User:bob");
        // Field 9 is written after field 1 (the ETag): [tag 9][length 3][1, 2, 3].
        assertThat(Arrays.copyOfRange(encoded, encoded.length - 5, encoded.length))
                .containsExactly(9, 3, 1, 2, 3);
        assertThatThrownBy(() -> new LocatorExtension(0x89, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void locatorsNeverKeepPartMd5sAndTombstonesCarryNoEtag() {
        Part withMd5 = new Part(5, 1024, 1, List.of(new SegmentRef(1, 0, 0)), MD5);
        CandyLocator locator = new CandyLocator(new Hlc(1, 0, 1), LocatorType.PUT, null, Map.of(), 1,
                List.of(withMd5));
        assertThat(locator.parts().get(0).md5Hex()).isNull();
        assertThat(locator.withAcl(new Hlc(2, 0, 1), ObjectAcl.NONE).etag()).isNull();
        CandyLocator tagged = locator(new ObjectEtag(MD5, 0));
        assertThat(tagged.withAcl(new Hlc(2, 0, 1), ObjectAcl.NONE).etag()).isEqualTo(tagged.etag());
        assertThatThrownBy(() -> new CandyLocator(new Hlc(1, 0, 1), LocatorType.DELETE, null,
                Map.of(), 1, List.of(), ObjectAcl.NONE, new ObjectEtag(MD5, 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
