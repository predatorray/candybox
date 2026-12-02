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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.client.CandyboxClient.CandyInfo;
import me.predatorray.candybox.client.CandyboxClient.Listing;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.common.ObjectEtag;
import org.junit.jupiter.api.Test;

class EtagTest {

    @Test
    void formatsAsQuoted32HexFromCrc32c() {
        // Left-padded to 32 hex chars so it has the visual shape of an MD5 ETag.
        assertThat(Etag.of(0x8f3a2b1c)).isEqualTo("\"0000000000000000000000008f3a2b1c\"");
        assertThat(Etag.unquoted(0x8f3a2b1c)).isEqualTo("0000000000000000000000008f3a2b1c");
        assertThat(Etag.unquoted(0x8f3a2b1c)).hasSize(32);
    }

    @Test
    void treatsCrcAsUnsigned32Bit() {
        // 0xffffffff must not become a negative/sign-extended value.
        assertThat(Etag.unquoted(0xffffffff)).isEqualTo("000000000000000000000000ffffffff");
        assertThat(Etag.unquoted(0)).isEqualTo("00000000000000000000000000000000");
    }

    @Test
    void parseTagAcceptsOnlyTheFormsEtagProduces() {
        var single = Etag.parseTag(Etag.of(0x8f3a2b1c, 1));
        assertThat(single).isEqualTo(new me.predatorray.candybox.common.CandyPrecondition.ContentTag(
                0x8f3a2b1c, 1));
        assertThat(Etag.parseTag(Etag.unquoted(0x1234, 3)))
                .isEqualTo(new me.predatorray.candybox.common.CandyPrecondition.ContentTag(0x1234, 3));
        var unmatchable = me.predatorray.candybox.common.CandyPrecondition.ContentTag.UNMATCHABLE;
        for (String bad : new String[]{null, "", "\"missing-etag\"", "W/\"" + Etag.unquoted(1) + "\"",
                "\"8f3a2b1c\"", "\"" + Etag.unquoted(1) + "-1\"", "\"" + Etag.unquoted(1) + "-x\"",
                "\"" + "0".repeat(31) + "\"", "\"" + "a".repeat(31) + "g\"", "\"" + "a".repeat(32) + "-0\"",
                "different-" + Etag.of(1)}) {
            assertThat(Etag.parseTag(bad)).as(String.valueOf(bad)).isEqualTo(unmatchable);
        }
        // A stored MD5 ETag parses to an MD5-kind tag, with "-N" (N >= 1, including -1).
        var md5 = me.predatorray.candybox.common.CandyPrecondition.ContentTag.md5(
                "900150983cd24fb0d6963f7d28e17f72", 0);
        assertThat(Etag.parseTag("\"900150983CD24FB0D6963F7D28E17F72\"")).isEqualTo(md5);
        assertThat(Etag.parseTag("ffffffff00000000000000008f3a2b1c")).isEqualTo(
                me.predatorray.candybox.common.CandyPrecondition.ContentTag.md5(
                        "ffffffff00000000000000008f3a2b1c", 0));
        assertThat(Etag.parseTag("\"900150983cd24fb0d6963f7d28e17f72-1\"")).isEqualTo(
                me.predatorray.candybox.common.CandyPrecondition.ContentTag.md5(
                        "900150983cd24fb0d6963f7d28e17f72", 1));
        assertThat(Etag.parseTag("900150983cd24fb0d6963f7d28e17f72-12").partCount()).isEqualTo(12);
        // Weak comparison (If-None-Match) ignores the W/ prefix; strong comparison does not.
        assertThat(Etag.parseTag("W/" + Etag.of(0x1234, 1), true)).isEqualTo(
                new me.predatorray.candybox.common.CandyPrecondition.ContentTag(0x1234, 1));
    }

    @Test
    void bodyEtagIsTheHexMd5() {
        // RFC 1321 test vectors.
        assertThat(Etag.ofBody(new byte[0])).isEqualTo("\"d41d8cd98f00b204e9800998ecf8427e\"");
        assertThat(Etag.ofBody("abc".getBytes(StandardCharsets.US_ASCII)))
                .isEqualTo("\"900150983cd24fb0d6963f7d28e17f72\"");
    }

    @Test
    void storedEtagWinsOverTheCrcFormAndKeepsItsMultipartSuffix() {
        ObjectEtag multi = new ObjectEtag("900150983cd24fb0d6963f7d28e17f72", 1);
        assertThat(Etag.of(new CandyInfo(3, null, Map.of(), 7, 0, 1, multi)))
                .isEqualTo("\"900150983cd24fb0d6963f7d28e17f72-1\"");
        assertThat(Etag.of(new CandyInfo(3, null, Map.of(), 7, 0, 2)))
                .isEqualTo("\"00000000000000000000000000000007-2\"");
        assertThat(Etag.unquoted(new Listing.Entry("k", 3, 0, 7, 1, multi)))
                .isEqualTo("900150983cd24fb0d6963f7d28e17f72-1");
        assertThat(Etag.unquoted(new Listing.Entry("k", 3, 0))).isNull();
        assertThat(Etag.unquoted(new PartUploadInfo(1, 7, 3, "900150983cd24fb0d6963f7d28e17f72")))
                .isEqualTo("900150983cd24fb0d6963f7d28e17f72");
        assertThat(Etag.unquoted(new PartUploadInfo(1, 7, 3))).isEqualTo(Etag.unquoted(7));
    }

    @Test
    void partEtagParsesBothTheMd5AndTheCrcItEncodes() {
        PartUploadInfo md5 = Etag.parsePartEtag(2, "\"900150983CD24FB0D6963F7D28E17F72\"");
        assertThat(md5.partNumber()).isEqualTo(2);
        assertThat(md5.md5Hex()).isEqualTo("900150983cd24fb0d6963f7d28e17f72");
        assertThat(md5.crc32c()).isEqualTo(0x28e17f72);

        PartUploadInfo crc = Etag.parsePartEtag(1, Etag.of(0x8f3a2b1c));
        assertThat(crc.crc32c()).isEqualTo(0x8f3a2b1c);
        assertThat(crc.md5Hex()).isEqualTo(Etag.unquoted(0x8f3a2b1c));

        // A short CRC hex (or a "-N" suffix) is still read as a CRC, with no MD5 to match.
        PartUploadInfo shortCrc = Etag.parsePartEtag(1, "8f3a2b1c");
        assertThat(shortCrc.crc32c()).isEqualTo(0x8f3a2b1c);
        assertThat(shortCrc.md5Hex()).isNull();
        assertThat(Etag.parsePartEtag(1, "\"0000000000000000000000008f3a2b1c-3\"").md5Hex()).isNull();
        assertThat(List.of(Etag.parsePartEtag(1, "0000000000000000000000008f3a2b1c")))
                .extracting(PartUploadInfo::crc32c).containsExactly(0x8f3a2b1c);
    }
}
