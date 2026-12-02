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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class ObjectEtagTest {

    @Test
    void rendersSingleAndMultipartForms() {
        byte[] abcMd5 = ObjectEtag.fromHex("900150983cd24fb0d6963f7d28e17f72"); // RFC 1321 "abc"
        assertThat(ObjectEtag.newMd5().digest("abc".getBytes(StandardCharsets.US_ASCII)))
                .isEqualTo(abcMd5);
        assertThat(ObjectEtag.singlePart(abcMd5).render()).isEqualTo("900150983cd24fb0d6963f7d28e17f72");
        assertThat(new ObjectEtag("900150983CD24FB0D6963F7D28E17F72", 3).render())
                .isEqualTo("900150983cd24fb0d6963f7d28e17f72-3");
    }

    @Test
    void multipartIsMd5OfConcatenatedBinaryPartMd5s() {
        String a = "0cc175b9c0f1b6a831c399e269772661"; // MD5("a")
        String b = "92eb5ffee6ae2fec3ad71c777531578f"; // MD5("b")
        byte[] concat = new byte[32];
        System.arraycopy(ObjectEtag.fromHex(a), 0, concat, 0, 16);
        System.arraycopy(ObjectEtag.fromHex(b), 0, concat, 16, 16);
        ObjectEtag etag = ObjectEtag.multipart(List.of(a, b));
        assertThat(etag.md5Hex()).isEqualTo(ObjectEtag.toHex(ObjectEtag.newMd5().digest(concat)));
        assertThat(etag.multipartCount()).isEqualTo(2);
        assertThat(ObjectEtag.multipart(List.of(a)).render()).endsWith("-1");
    }

    @Test
    void rejectsMalformedDigests() {
        assertThatThrownBy(() -> new ObjectEtag("abc", 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ObjectEtag("zz0150983cd24fb0d6963f7d28e17f72", 0))
                .isInstanceOf(IllegalArgumentException.class);
        // Non-ASCII digits are not hex.
        assertThatThrownBy(() -> new ObjectEtag("١" + "00150983cd24fb0d6963f7d28e17f72", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ObjectEtag("900150983cd24fb0d6963f7d28e17f72", -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ObjectEtag.multipart(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ObjectEtag.toHex(new byte[15]))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
