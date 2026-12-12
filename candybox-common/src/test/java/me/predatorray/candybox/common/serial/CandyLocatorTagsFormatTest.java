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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.LocatorExtension;
import me.predatorray.candybox.common.LocatorType;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.exception.ValidationException;
import org.junit.jupiter.api.Test;

/** Locator v4 extension field 3: the object's tag set (#250). */
class CandyLocatorTagsFormatTest {

    private static final String MD5 = "900150983cd24fb0d6963f7d28e17f72";
    private static final ObjectHeaders HEADERS =
            new ObjectHeaders(Map.of(ObjectHeaders.CACHE_CONTROL, "no-store"));
    private static final ObjectTags TAGS = new ObjectTags(Map.of("b", "2", "a", "", "c d", "e&f"));

    private static CandyLocator locator(ObjectTags tags, List<LocatorExtension> extensions) {
        return new CandyLocator(new Hlc(42, 7, 1), LocatorType.PUT, "text/plain", Map.of("a", "b"),
                1000L, List.of(new Part(5, 1024, 1, List.of(new SegmentRef(20, 0, 0)))),
                new ObjectAcl("User:alice", List.of()), new ObjectEtag(MD5, 0), HEADERS, tags,
                extensions);
    }

    private static byte[] tagsPayload(ObjectTags tags) {
        BinaryWriter w = new BinaryWriter(64);
        tags.writeTo(w);
        return w.toByteArray();
    }

    @Test
    void roundTripsTagsAsNonCriticalFieldThreeWithoutAVersionBump() {
        CandyLocator original = locator(TAGS, List.of());
        byte[] encoded = CandyLocatorSerializer.serialize(original);
        assertThat(encoded[0]).isEqualTo((byte) 4);
        CandyLocator decoded = CandyLocatorSerializer.deserialize(encoded);
        assertThat(decoded).isEqualTo(original);
        assertThat(decoded.tags().values().keySet()).containsExactly("a", "b", "c d");
        assertThat(decoded.extensions()).isEmpty();

        // Field 3 is the last field, after the headers (field 2), with no critical bit.
        byte[] payload = tagsPayload(TAGS);
        int tagAt = encoded.length - payload.length - 1 - 1; // [tag][1-byte length][payload]
        assertThat(encoded[tagAt]).isEqualTo((byte) CandyLocatorSerializer.TAG_TAGS);
        assertThat(Arrays.copyOfRange(encoded, tagAt + 2, encoded.length)).isEqualTo(payload);
    }

    @Test
    void aLocatorWithoutTagsIsByteIdenticalToTheHeadersOnlyEncoding() {
        CandyLocator plain = locator(ObjectTags.EMPTY, List.of());
        CandyLocator headersOnly = new CandyLocator(plain.hlc(), plain.type(), plain.contentType(),
                plain.userMetadata(), plain.createdAtMillis(), plain.parts(), plain.acl(),
                plain.etag(), plain.headers());
        assertThat(CandyLocatorSerializer.serialize(plain))
                .isEqualTo(CandyLocatorSerializer.serialize(headersOnly));
    }

    @Test
    void aReaderThatPredatesTagsKeepsThemOpaqueAndWritesThemBackUnchanged() {
        // An older v4 reader holds field 3 as an unknown, non-critical extension; its rewrites
        // (ACL change, copy, rename, relay) must encode the very bytes a current writer produces.
        CandyLocator asOlderReaderSeesIt = locator(ObjectTags.EMPTY, List.of(
                new LocatorExtension(CandyLocatorSerializer.TAG_TAGS, tagsPayload(TAGS))));
        byte[] fromOlderReader = CandyLocatorSerializer.serialize(
                asOlderReaderSeesIt.withAcl(new Hlc(42, 7, 1), new ObjectAcl("User:alice", List.of())));
        assertThat(fromOlderReader).isEqualTo(CandyLocatorSerializer.serialize(locator(TAGS, List.of())));
        assertThat(CandyLocatorSerializer.deserialize(fromOlderReader).tags()).isEqualTo(TAGS);
    }

    @Test
    void withTagsKeepsEveryOtherFieldAndTombstonesCarryNone() {
        CandyLocator original = locator(TAGS, List.of(new LocatorExtension(9, new byte[] {1})));
        CandyLocator retagged = original.withTags(new Hlc(43, 0, 1), ObjectTags.EMPTY);
        assertThat(retagged.tags().isEmpty()).isTrue();
        assertThat(retagged.etag()).isEqualTo(original.etag());
        assertThat(retagged.createdAtMillis()).isEqualTo(original.createdAtMillis());
        assertThat(retagged.headers()).isEqualTo(original.headers());
        assertThat(retagged.extensions()).isEqualTo(original.extensions());
        assertThat(original.withAcl(new Hlc(43, 0, 1), ObjectAcl.NONE).tags()).isEqualTo(TAGS);
        assertThatThrownBy(() -> new CandyLocator(new Hlc(1, 0, 1), LocatorType.DELETE, null,
                Map.of(), 1, List.of(), ObjectAcl.NONE, null, ObjectHeaders.EMPTY, TAGS))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedTagFields() {
        ObjectTags one = new ObjectTags(Map.of("k", "v"));
        byte[] valid = CandyLocatorSerializer.serialize(new CandyLocator(new Hlc(1, 0, 1),
                LocatorType.PUT, null, Map.of(), 1, List.of(), ObjectAcl.NONE, null,
                ObjectHeaders.EMPTY, one));
        // ... [tag=3][len=5][count=1][1]"k"[1]"v"
        int countAt = valid.length - 5;
        assertThat(valid[countAt - 2]).isEqualTo((byte) CandyLocatorSerializer.TAG_TAGS);

        byte[] hugeCount = valid.clone();
        hugeCount[countAt] = 0x7f;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(hugeCount))
                .isInstanceOf(SerializationException.class);
        byte[] critical = valid.clone();
        critical[countAt - 2] = (byte) (0x80 | CandyLocatorSerializer.TAG_TAGS);
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(critical))
                .isInstanceOf(SerializationException.class).hasMessageContaining("critical");
        byte[] trailing = valid.clone();
        trailing[countAt] = 0;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(trailing))
                .isInstanceOf(SerializationException.class).hasMessageContaining("Trailing");
    }

    @Test
    void validateEnforcesTheS3Limits() {
        Map<String, String> ten = new LinkedHashMap<>();
        for (int i = 0; i < 10; i++) {
            ten.put("k".repeat(127) + i, "v".repeat(256));
        }
        new ObjectTags(ten).validate();
        ten.put("eleventh", "v");
        assertThatThrownBy(() -> new ObjectTags(ten).validate())
                .isInstanceOf(ValidationException.class).hasMessageContaining("10");
        for (ObjectTags bad : List.of(new ObjectTags(Map.of("", "v")),
                new ObjectTags(Map.of("k".repeat(129), "v")),
                new ObjectTags(Map.of("k", "v".repeat(257))),
                new ObjectTags(Map.of("k\r\n", "v")))) {
            assertThatThrownBy(bad::validate).isInstanceOf(ValidationException.class);
        }
        // Lengths count Unicode characters (code points), as S3 does: 128 non-ASCII characters are
        // fine, including supplementary-plane ones that take two UTF-16 units each.
        new ObjectTags(Map.of("é".repeat(128), "漢".repeat(256))).validate();
        String emoji = new String(Character.toChars(0x1F36C)); // candy, a surrogate pair
        new ObjectTags(Map.of(emoji.repeat(128), emoji.repeat(256))).validate();
        assertThatThrownBy(() -> new ObjectTags(Map.of(emoji.repeat(129), "v")).validate())
                .isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> new ObjectTags(Map.of("k", emoji.repeat(257))).validate())
                .isInstanceOf(ValidationException.class);
    }
}
