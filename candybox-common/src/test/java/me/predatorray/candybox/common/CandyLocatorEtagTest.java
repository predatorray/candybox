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

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.checksum.Crc32c;
import org.junit.jupiter.api.Test;

class CandyLocatorEtagTest {

    private static final Hlc HLC = new Hlc(1, 0, 1);

    private static Part part(int crc) {
        return new Part(4, 4, crc, List.of(new SegmentRef(1, 0, 0)));
    }

    private static CandyLocator locator(Part... parts) {
        return new CandyLocator(HLC, LocatorType.PUT, null, Map.of(), 0, List.of(parts));
    }

    @Test
    void singlePartTagIsThePartCrc() {
        CandyLocator loc = locator(part(0x1234));
        assertThat(loc.etagCrc32c()).isEqualTo(0x1234).isEqualTo(loc.crc32c());
        assertThat(loc.partCount()).isEqualTo(1);
    }

    @Test
    void multipartTagIsTheCrcOfThePartCrcsInOrder() {
        CandyLocator loc = locator(part(0xdeadbeef), part(7));
        int expected = Crc32c.of(ByteBuffer.allocate(8).putInt(0xdeadbeef).putInt(7).array());
        assertThat(loc.etagCrc32c()).isEqualTo(expected);
        assertThat(loc.partCount()).isEqualTo(2);
        // Any part (not just the first) changes the tag, and so does the order.
        assertThat(locator(part(0xdeadbeef), part(8)).etagCrc32c()).isNotEqualTo(expected);
        assertThat(locator(part(7), part(0xdeadbeef)).etagCrc32c()).isNotEqualTo(expected);
    }

    @Test
    void tombstoneHasNoTagAndNoParts() {
        CandyLocator tomb = CandyLocator.tombstone(HLC, 0);
        assertThat(tomb.etagCrc32c()).isZero();
        assertThat(tomb.partCount()).isZero();
    }
}
