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

import java.util.List;
import me.predatorray.candybox.common.exception.PreconditionFailedException;

/**
 * An HTTP-style precondition on one key, evaluated by the partition owner against the live
 * version it resolves for the operation, under the same engine write lock as the write itself.
 * That makes a conditional write atomic per key: there is no window between the check and the
 * commit, and a fenced (stale) owner cannot commit a write that passed its check.
 *
 * <p>Entity tags are Candybox content tags: the {@link CandyLocator#etagCrc32c()} of the object and
 * its part count (the S3 gateway's {@code "<crc>"} / {@code "<crc>-N"} ETag). Evaluation follows
 * RFC 9110 §13.2.2: {@code If-Match} takes precedence over {@code If-Unmodified-Since}, and
 * {@code If-None-Match} over {@code If-Modified-Since}. Dates compare at whole-second precision,
 * as HTTP dates do. A tombstoned or never-written key is absent.
 *
 * @param ifMatch               the object must exist and carry one of these tags; {@code null} = no condition
 * @param ifNoneMatch           the object must not exist ({@link EntityTags#ANY}) or must not carry
 *                              one of these tags; {@code null} = no condition
 * @param ifModifiedSinceMillis the object must have been modified after this time; {@link #NO_DATE} = none
 * @param ifUnmodifiedSinceMillis the object must not have been modified after this time; {@link #NO_DATE} = none
 */
public record CandyPrecondition(EntityTags ifMatch, EntityTags ifNoneMatch,
                                long ifModifiedSinceMillis, long ifUnmodifiedSinceMillis) {

    /** Sentinel for an absent date condition. */
    public static final long NO_DATE = Long.MIN_VALUE;

    /** No condition: every state satisfies it. */
    public static final CandyPrecondition NONE = new CandyPrecondition(null, null, NO_DATE, NO_DATE);

    /** {@code If-None-Match: *}: create only. */
    public static final CandyPrecondition MUST_NOT_EXIST =
            new CandyPrecondition(null, EntityTags.ANY, NO_DATE, NO_DATE);

    /** {@code If-Match: <tag>}. */
    public static CandyPrecondition ifMatch(ContentTag tag) {
        return new CandyPrecondition(EntityTags.of(tag), null, NO_DATE, NO_DATE);
    }

    /** Never {@code null}: a null argument means {@link #NONE}. */
    public static CandyPrecondition orNone(CandyPrecondition precondition) {
        return precondition == null ? NONE : precondition;
    }

    /** Whether this carries no condition at all (the unconditional, pre-existing behavior). */
    public boolean isNone() {
        return ifMatch == null && ifNoneMatch == null && ifModifiedSinceMillis == NO_DATE
                && ifUnmodifiedSinceMillis == NO_DATE;
    }

    /** Evaluates against a resolved live locator, or {@code null} when the key is absent. */
    public void check(CandyLocator live) {
        if (live == null || live.type() == LocatorType.DELETE) {
            check(false, 0, 0, 0);
        } else {
            check(true, live.etagCrc32c(), Math.max(1, live.partCount()), live.createdAtMillis());
        }
    }

    /**
     * Evaluates against the target's state.
     *
     * @throws PreconditionFailedException if the precondition does not hold
     */
    public void check(boolean exists, int crc32c, int partCount, long lastModifiedMillis) {
        long lastModifiedSecond = Math.floorDiv(lastModifiedMillis, 1000L);
        if (ifMatch != null) {
            if (!exists) {
                throw new PreconditionFailedException(true, "If-Match on a missing object");
            }
            if (!ifMatch.matches(crc32c, partCount)) {
                throw new PreconditionFailedException(false, "If-Match did not match");
            }
        } else if (ifUnmodifiedSinceMillis != NO_DATE && exists
                && lastModifiedSecond > Math.floorDiv(ifUnmodifiedSinceMillis, 1000L)) {
            throw new PreconditionFailedException(false, "modified since If-Unmodified-Since");
        }
        if (ifNoneMatch != null) {
            if (exists && ifNoneMatch.matches(crc32c, partCount)) {
                throw new PreconditionFailedException(false, ifNoneMatch.any()
                        ? "If-None-Match: * on an existing object" : "If-None-Match matched");
            }
        } else if (ifModifiedSinceMillis != NO_DATE && exists
                && lastModifiedSecond <= Math.floorDiv(ifModifiedSinceMillis, 1000L)) {
            throw new PreconditionFailedException(false, "not modified since If-Modified-Since");
        }
    }

    /**
     * A content tag: the object's {@link CandyLocator#etagCrc32c()} and part count. A tag whose
     * {@code partCount} is below 1 never matches; it stands for an entity tag Candybox could not
     * have produced (a weak tag, or another server's format).
     */
    public record ContentTag(int crc32c, int partCount) {

        /** A tag that matches no object. */
        public static final ContentTag UNMATCHABLE = new ContentTag(0, 0);

        public boolean matches(int otherCrc32c, int otherPartCount) {
            return partCount >= 1 && crc32c == otherCrc32c && partCount == otherPartCount;
        }
    }

    /**
     * The entity-tag operand of {@code If-Match} / {@code If-None-Match}: {@code *} (any existing
     * object) or a list of tags.
     */
    public record EntityTags(boolean any, List<ContentTag> tags) {

        /** The wire format bounds a tag list to this many entries. */
        public static final int MAX_TAGS = 64;

        public static final EntityTags ANY = new EntityTags(true, List.of());

        public EntityTags {
            tags = tags == null ? List.of() : List.copyOf(tags);
            if (tags.size() > MAX_TAGS) {
                throw new IllegalArgumentException("At most " + MAX_TAGS + " entity tags");
            }
            if (!any && tags.isEmpty()) {
                throw new IllegalArgumentException("An entity-tag condition needs * or a tag");
            }
        }

        public static EntityTags of(ContentTag... tags) {
            return new EntityTags(false, List.of(tags));
        }

        /** Whether an existing object with this tag matches. */
        public boolean matches(int crc32c, int partCount) {
            if (any) {
                return true;
            }
            for (ContentTag t : tags) {
                if (t.matches(crc32c, partCount)) {
                    return true;
                }
            }
            return false;
        }
    }
}
