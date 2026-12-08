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
package me.predatorray.candybox.lsm.engine;

import java.util.Map;
import me.predatorray.candybox.common.CandyLocator;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;

/**
 * Metadata about a live Candy, returned by {@code headCandy} and as part of {@code putCandy}/
 * {@code getCandy}. Derived from the winning {@link CandyLocator} without reading the bytes.
 *
 * @param contentLength   length in bytes
 * @param contentType     optional content type
 * @param userMetadata    user metadata map
 * @param crc32c          the content tag ({@link CandyLocator#etagCrc32c()}): the whole-object
 *                        CRC32C of a single-part Candy, or the CRC32C of the part CRCs of a
 *                        multipart one
 * @param hlc             the LWW timestamp of the winning write
 * @param createdAtMillis creation wall-clock time
 * @param partCount       the locator's part count ({@code > 1} only for a multipart Candy, or a
 *                        zero-copy copy/rename of one)
 * @param etag            the stored S3 ETag ({@link CandyLocator#etag()}), or {@code null} for a
 *                        Candy written before ETags were stored
 * @param headers         the stored standard object headers ({@link CandyLocator#headers()});
 *                        never null
 * @param tags            the object's tag set ({@link CandyLocator#tags()}); never null
 */
public record CandyMetadata(
        long contentLength,
        String contentType,
        Map<String, String> userMetadata,
        int crc32c,
        Hlc hlc,
        long createdAtMillis,
        int partCount,
        ObjectEtag etag,
        ObjectHeaders headers,
        ObjectTags tags) {

    public CandyMetadata {
        headers = ObjectHeaders.orEmpty(headers);
        tags = ObjectTags.orEmpty(tags);
    }

    /** Metadata without object tags. */
    public CandyMetadata(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, Hlc hlc, long createdAtMillis, int partCount, ObjectEtag etag,
                         ObjectHeaders headers) {
        this(contentLength, contentType, userMetadata, crc32c, hlc, createdAtMillis, partCount, etag,
                headers, ObjectTags.EMPTY);
    }

    /** Metadata without stored object headers. */
    public CandyMetadata(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, Hlc hlc, long createdAtMillis, int partCount, ObjectEtag etag) {
        this(contentLength, contentType, userMetadata, crc32c, hlc, createdAtMillis, partCount, etag,
                ObjectHeaders.EMPTY);
    }

    /** Metadata without a stored ETag. */
    public CandyMetadata(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, Hlc hlc, long createdAtMillis, int partCount) {
        this(contentLength, contentType, userMetadata, crc32c, hlc, createdAtMillis, partCount, null);
    }

    /** Single-part metadata (part count {@code 1}). */
    public CandyMetadata(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, Hlc hlc, long createdAtMillis) {
        this(contentLength, contentType, userMetadata, crc32c, hlc, createdAtMillis, 1);
    }

    public static CandyMetadata from(CandyLocator locator) {
        return new CandyMetadata(locator.contentLength(), locator.contentType(),
                locator.userMetadata(), locator.etagCrc32c(), locator.hlc(),
                locator.createdAtMillis(), Math.max(1, locator.partCount()), locator.etag(),
                locator.headers(), locator.tags());
    }
}
