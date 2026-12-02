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
package me.predatorray.candybox.lsm.syrup;

import java.util.List;
import me.predatorray.candybox.common.SegmentRef;

/**
 * The result of streaming one Candy's bytes into Syrups.
 *
 * @param segments      the contiguous Syrup segments holding the bytes, in order
 * @param contentLength total bytes written
 * @param crc32c        whole-object end-to-end CRC32C, stored in the CandyLocator for read validation
 * @param md5Hex        MD5 of the bytes (lowercase hex), the basis of the S3 ETag; {@code null} when
 *                      not computed
 */
public record SyrupWriteResult(List<SegmentRef> segments, long contentLength, int crc32c,
                               String md5Hex) {

    /** A result without an MD5. */
    public SyrupWriteResult(List<SegmentRef> segments, long contentLength, int crc32c) {
        this(segments, contentLength, crc32c, null);
    }
}
