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

import io.netty.handler.codec.http.HttpHeaders;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import me.predatorray.candybox.common.CandyPrecondition;

/**
 * Translates S3 conditional-write headers into {@link CandyPrecondition}s. The gateway never
 * evaluates them itself: they travel with the request to the key's partition owner, which checks
 * them against the live version atomically with the write, so concurrent writers going through
 * different gateways cannot both pass a check (issue #242).
 *
 * <ul>
 *   <li>Destination ({@link #destination}): {@code If-Match} and {@code If-None-Match} on
 *   PutObject, CompleteMultipartUpload, CopyObject and DeleteObject.</li>
 *   <li>Copy source ({@link #copySource}): {@code x-amz-copy-source-if-match},
 *   {@code -if-none-match}, {@code -if-modified-since} and {@code -if-unmodified-since} on
 *   CopyObject and UploadPartCopy.</li>
 * </ul>
 * An entity tag Candybox could not have produced never matches; an unparseable date is ignored,
 * as RFC 9110 §13.1.3 and §13.1.4 require.
 */
final class S3Preconditions {

    private S3Preconditions() {
    }

    /** The destination precondition of a write, {@link CandyPrecondition#NONE} if unconditional. */
    static CandyPrecondition destination(HttpHeaders headers) {
        return of(entityTags(headers.get("If-Match")), weakEntityTags(headers.get("If-None-Match")),
                CandyPrecondition.NO_DATE, CandyPrecondition.NO_DATE);
    }

    /** The copy-source precondition, {@link CandyPrecondition#NONE} if unconditional. */
    static CandyPrecondition copySource(HttpHeaders headers) {
        return of(entityTags(headers.get("x-amz-copy-source-if-match")),
                weakEntityTags(headers.get("x-amz-copy-source-if-none-match")),
                httpDate(headers.get("x-amz-copy-source-if-modified-since")),
                httpDate(headers.get("x-amz-copy-source-if-unmodified-since")));
    }

    /** {@code If-Match: <etag>} from a DeleteObjects {@code <ETag>}, NONE if absent. */
    static CandyPrecondition ifMatch(String etag) {
        CandyPrecondition.EntityTags tags = entityTags(etag);
        return of(tags, null, CandyPrecondition.NO_DATE, CandyPrecondition.NO_DATE);
    }

    private static CandyPrecondition of(CandyPrecondition.EntityTags ifMatch,
                                        CandyPrecondition.EntityTags ifNoneMatch,
                                        long ifModifiedSince, long ifUnmodifiedSince) {
        CandyPrecondition p = new CandyPrecondition(ifMatch, ifNoneMatch, ifModifiedSince,
                ifUnmodifiedSince);
        return p.isNone() ? CandyPrecondition.NONE : p;
    }

    /** {@code *} or a comma-separated entity-tag list; {@code null} for an absent/blank header. */
    static CandyPrecondition.EntityTags entityTags(String header) {
        return entityTags(header, false);
    }

    /** {@link #entityTags(String)} with weak comparison: the If-None-Match operand. */
    static CandyPrecondition.EntityTags weakEntityTags(String header) {
        return entityTags(header, true);
    }

    private static CandyPrecondition.EntityTags entityTags(String header, boolean weak) {
        if (header == null || header.isBlank()) {
            return null;
        }
        String value = header.trim();
        if (value.equals("*")) {
            return CandyPrecondition.EntityTags.ANY;
        }
        List<CandyPrecondition.ContentTag> tags = new ArrayList<>();
        for (String token : value.split(",")) {
            if (token.isBlank()) {
                continue;
            }
            if (tags.size() == CandyPrecondition.EntityTags.MAX_TAGS) {
                throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                        "At most " + CandyPrecondition.EntityTags.MAX_TAGS
                                + " entity tags are supported in one condition");
            }
            tags.add(Etag.parseTag(token, weak));
        }
        return tags.isEmpty() ? null : new CandyPrecondition.EntityTags(false, tags);
    }

    /** An HTTP date in epoch millis, or {@link CandyPrecondition#NO_DATE} if absent/invalid. */
    static long httpDate(String header) {
        if (header == null || header.isBlank()) {
            return CandyPrecondition.NO_DATE;
        }
        try {
            return ZonedDateTime.parse(header.trim(), DateTimeFormatter.RFC_1123_DATE_TIME)
                    .toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            return CandyPrecondition.NO_DATE;
        }
    }
}
