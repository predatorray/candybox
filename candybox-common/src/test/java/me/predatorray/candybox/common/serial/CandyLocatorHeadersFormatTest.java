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
import me.predatorray.candybox.common.Part;
import me.predatorray.candybox.common.SegmentRef;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.exception.ValidationException;
import org.junit.jupiter.api.Test;

/** Locator v4 extension field 2: the standard object headers (#244). */
class CandyLocatorHeadersFormatTest {

    private static final String MD5 = "900150983cd24fb0d6963f7d28e17f72";
    private static final ObjectHeaders HEADERS = new ObjectHeaders(Map.of(
            ObjectHeaders.CACHE_CONTROL, "max-age=60",
            ObjectHeaders.CONTENT_DISPOSITION, "attachment; filename=\"a b.txt\"",
            ObjectHeaders.CONTENT_ENCODING, "gzip",
            ObjectHeaders.CONTENT_LANGUAGE, "en-US",
            ObjectHeaders.EXPIRES, "Thu, 01 Dec 1994 16:00:00 GMT"));

    private static CandyLocator locator(ObjectHeaders headers, List<LocatorExtension> extensions) {
        return new CandyLocator(new Hlc(42, 7, 1), LocatorType.PUT, "text/plain", Map.of("a", "b"),
                1000L, List.of(new Part(5, 1024, 1, List.of(new SegmentRef(20, 0, 0)))),
                new ObjectAcl("User:alice", List.of()), new ObjectEtag(MD5, 0), headers, extensions);
    }

    private static byte[] headersPayload(ObjectHeaders headers) {
        BinaryWriter w = new BinaryWriter(64);
        headers.writeTo(w);
        return w.toByteArray();
    }

    @Test
    void roundTripsHeadersAsNonCriticalFieldTwoWithoutAVersionBump() {
        CandyLocator original = locator(HEADERS, List.of());
        byte[] encoded = CandyLocatorSerializer.serialize(original);
        assertThat(encoded[0]).isEqualTo(CandyLocatorSerializer.FORMAT_VERSION).isEqualTo((byte) 4);
        CandyLocator decoded = CandyLocatorSerializer.deserialize(encoded);
        assertThat(decoded).isEqualTo(original);
        assertThat(decoded.headers().get(ObjectHeaders.CONTENT_DISPOSITION))
                .isEqualTo("attachment; filename=\"a b.txt\"");
        assertThat(decoded.extensions()).isEmpty();

        // Field 2 is the last field, after the ETag (field 1), and its tag has no critical bit.
        byte[] payload = headersPayload(HEADERS);
        int lengthBytes = payload.length < 128 ? 1 : 2; // [tag][varint length][payload]
        int tagAt = encoded.length - payload.length - lengthBytes - 1;
        assertThat(encoded[tagAt]).isEqualTo((byte) CandyLocatorSerializer.TAG_HEADERS);
        assertThat(Arrays.copyOfRange(encoded, tagAt + 1 + lengthBytes, encoded.length))
                .isEqualTo(payload);
    }

    @Test
    void aLocatorWithoutHeadersIsByteIdenticalToTheEtagOnlyEncoding() {
        CandyLocator plain = locator(ObjectHeaders.EMPTY, List.of());
        CandyLocator etagOnly = new CandyLocator(plain.hlc(), plain.type(), plain.contentType(),
                plain.userMetadata(), plain.createdAtMillis(), plain.parts(), plain.acl(),
                plain.etag());
        assertThat(CandyLocatorSerializer.serialize(plain))
                .isEqualTo(CandyLocatorSerializer.serialize(etagOnly));
    }

    @Test
    void aReaderThatPredatesHeadersKeepsThemOpaqueAndWritesThemBackUnchanged() {
        // What an older v4 reader holds after decoding: field 2 as an unknown, non-critical
        // extension. It must encode to exactly the bytes a current writer produces, so the
        // headers survive that reader's rewrites (ACL change, copy, rename, relay).
        CandyLocator asOlderReaderSeesIt = locator(ObjectHeaders.EMPTY, List.of(
                new LocatorExtension(CandyLocatorSerializer.TAG_HEADERS, headersPayload(HEADERS))));
        byte[] fromOlderReader = CandyLocatorSerializer.serialize(
                asOlderReaderSeesIt.withAcl(new Hlc(42, 7, 1), new ObjectAcl("User:alice", List.of())));
        assertThat(fromOlderReader).isEqualTo(CandyLocatorSerializer.serialize(
                locator(HEADERS, List.of())));
        assertThat(CandyLocatorSerializer.deserialize(fromOlderReader).headers()).isEqualTo(HEADERS);
    }

    @Test
    void rewritesKeepTheHeadersAndTombstonesCarryNone() {
        CandyLocator original = locator(HEADERS, List.of());
        assertThat(original.withAcl(new Hlc(43, 0, 1), ObjectAcl.NONE).headers()).isEqualTo(HEADERS);
        assertThatThrownBy(() -> new CandyLocator(new Hlc(1, 0, 1), LocatorType.DELETE, null,
                Map.of(), 1, List.of(), ObjectAcl.NONE, null, HEADERS))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(CandyLocator.tombstone(new Hlc(1, 0, 1), 1).headers().isEmpty()).isTrue();
    }

    @Test
    void rejectsMalformedHeaderFields() {
        byte[] valid = CandyLocatorSerializer.serialize(locator(
                new ObjectHeaders(Map.of(ObjectHeaders.CACHE_CONTROL, "x")), List.of()));
        // ... [tag=2][len=17][count=1][13]"cache-control"[1]"x"
        int countAt = valid.length - 17;
        assertThat(valid[countAt - 2]).isEqualTo((byte) CandyLocatorSerializer.TAG_HEADERS);
        assertThat(valid[countAt]).isEqualTo((byte) 1);

        byte[] upperCase = valid.clone();
        upperCase[countAt + 2] = 'C';
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(upperCase))
                .isInstanceOf(SerializationException.class).hasMessageContaining("lower case");

        byte[] hugeCount = valid.clone();
        hugeCount[countAt] = 0x7f;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(hugeCount))
                .isInstanceOf(SerializationException.class);

        byte[] critical = valid.clone();
        critical[countAt - 2] = (byte) (0x80 | CandyLocatorSerializer.TAG_HEADERS);
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(critical))
                .isInstanceOf(SerializationException.class).hasMessageContaining("critical");

        // A trailing byte inside the field (count 0, then the old entry) is rejected.
        byte[] trailing = valid.clone();
        trailing[countAt] = 0;
        assertThatThrownBy(() -> CandyLocatorSerializer.deserialize(trailing))
                .isInstanceOf(SerializationException.class).hasMessageContaining("Trailing");
    }

    @Test
    void headerSizeIsBoundedSeparatelyFromUserMetadata() {
        Map<String, String> big = new LinkedHashMap<>();
        big.put(ObjectHeaders.CONTENT_DISPOSITION, "x".repeat(ObjectHeaders.MAX_BYTES
                - ObjectHeaders.CONTENT_DISPOSITION.length()));
        ObjectHeaders atLimit = new ObjectHeaders(big);
        atLimit.validate();
        big.put(ObjectHeaders.CACHE_CONTROL, "y");
        assertThatThrownBy(() -> new ObjectHeaders(big).validate())
                .isInstanceOf(LimitExceededException.class);
        assertThatThrownBy(() -> new ObjectHeaders(Map.of("Cache-Control", "x")))
                .isInstanceOf(IllegalArgumentException.class);
        // Values that no HTTP response could carry are refused before they are stored.
        for (String bad : List.of("a\r\nX: 1", "a\nb", "a\u0000b", "a\u007fb")) {
            assertThatThrownBy(() -> new ObjectHeaders(Map.of(ObjectHeaders.EXPIRES, bad)).validate())
                    .as(bad).isInstanceOf(ValidationException.class)
                    .isNotInstanceOf(LimitExceededException.class);
        }
        new ObjectHeaders(Map.of(ObjectHeaders.CONTENT_DISPOSITION, "a\tb; filename=\"\u00e9.txt\""))
                .validate();
    }
}
