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

import java.util.List;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.ObjectEtag;

/**
 * A page of {@code listCandies} results over the merged, tombstone-suppressed view.
 *
 * @param entries        the keys on this page, in scan order
 * @param nextStartAfter continuation cursor (pass as {@code startAfter} to resume), or {@code null}
 *                       when the listing is exhausted
 * @param commonPrefixes the rolled-up prefixes on this page (delimiter scans only), in scan order
 */
public record ListResult(List<ListEntry> entries, String nextStartAfter, List<String> commonPrefixes) {

    public ListResult {
        entries = List.copyOf(entries);
        commonPrefixes = List.copyOf(commonPrefixes);
    }

    public ListResult(List<ListEntry> entries, String nextStartAfter) {
        this(entries, nextStartAfter, List.of());
    }

    public boolean isTruncated() {
        return nextStartAfter != null;
    }

    /**
     * One listing row.
     *
     * @param key             the CandyKey
     * @param contentLength   length in bytes
     * @param createdAtMillis creation time
     * @param crc32c          the content tag ({@link CandyMetadata#crc32c()})
     * @param partCount       the stored part count ({@link CandyMetadata#partCount()})
     * @param etag            the stored S3 ETag ({@link CandyMetadata#etag()}), or {@code null}
     */
    public record ListEntry(CandyKey key, long contentLength, long createdAtMillis, int crc32c,
                            int partCount, ObjectEtag etag) {

        /** A row without a stored ETag. */
        public ListEntry(CandyKey key, long contentLength, long createdAtMillis, int crc32c,
                         int partCount) {
            this(key, contentLength, createdAtMillis, crc32c, partCount, null);
        }
    }
}
