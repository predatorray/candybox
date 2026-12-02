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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import me.predatorray.candybox.common.CandyPrecondition.ContentTag;
import me.predatorray.candybox.common.CandyPrecondition.EntityTags;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import org.junit.jupiter.api.Test;

class CandyPreconditionTest {

    private static final ContentTag TAG = new ContentTag(0x1234, 1);
    private static final long MODIFIED = 1_700_000_000_500L; // .5s into its second

    private static void passes(CandyPrecondition p, boolean exists) {
        assertThatCode(() -> p.check(exists, TAG.crc32c(), TAG.partCount(), MODIFIED))
                .doesNotThrowAnyException();
    }

    private static PreconditionFailedException fails(CandyPrecondition p, boolean exists) {
        Throwable t = org.assertj.core.api.Assertions.catchThrowable(
                () -> p.check(exists, TAG.crc32c(), TAG.partCount(), MODIFIED));
        assertThat(t).isInstanceOf(PreconditionFailedException.class);
        return (PreconditionFailedException) t;
    }

    @Test
    void noneAlwaysHolds() {
        assertThat(CandyPrecondition.NONE.isNone()).isTrue();
        passes(CandyPrecondition.NONE, true);
        passes(CandyPrecondition.NONE, false);
        assertThat(CandyPrecondition.orNone(null)).isSameAs(CandyPrecondition.NONE);
    }

    @Test
    void ifNoneMatchStarIsCreateOnly() {
        passes(CandyPrecondition.MUST_NOT_EXIST, false);
        assertThat(fails(CandyPrecondition.MUST_NOT_EXIST, true).targetAbsent()).isFalse();
    }

    @Test
    void ifMatchComparesTagAndPartCountAndReportsAbsence() {
        passes(CandyPrecondition.ifMatch(TAG), true);
        assertThat(fails(CandyPrecondition.ifMatch(new ContentTag(0x1234, 2)), true).targetAbsent())
                .isFalse();
        assertThat(fails(CandyPrecondition.ifMatch(new ContentTag(0x9999, 1)), true).targetAbsent())
                .isFalse();
        PreconditionFailedException absent = fails(CandyPrecondition.ifMatch(TAG), false);
        assertThat(absent.targetAbsent()).isTrue();
        assertThat(absent.getMessage()).startsWith(PreconditionFailedException.ABSENT + ":");
    }

    @Test
    void unmatchableTagNeverMatches() {
        fails(CandyPrecondition.ifMatch(ContentTag.UNMATCHABLE), true);
        passes(new CandyPrecondition(null, EntityTags.of(ContentTag.UNMATCHABLE),
                CandyPrecondition.NO_DATE, CandyPrecondition.NO_DATE), true);
        assertThat(new ContentTag(0, 0).matches(0, 0)).isFalse();
    }

    @Test
    void anyTagInAListMatches() {
        EntityTags tags = new EntityTags(false, List.of(new ContentTag(1, 1), TAG));
        passes(new CandyPrecondition(tags, null, CandyPrecondition.NO_DATE,
                CandyPrecondition.NO_DATE), true);
        fails(new CandyPrecondition(null, tags, CandyPrecondition.NO_DATE,
                CandyPrecondition.NO_DATE), true);
    }

    @Test
    void datesCompareAtSecondPrecision() {
        long sameSecond = MODIFIED - 500; // the start of the last-modified second
        CandyPrecondition modifiedSince = new CandyPrecondition(null, null, sameSecond,
                CandyPrecondition.NO_DATE);
        fails(modifiedSince, true); // not modified after the second it was written in
        passes(new CandyPrecondition(null, null, sameSecond - 1000, CandyPrecondition.NO_DATE), true);

        CandyPrecondition unmodifiedSince = new CandyPrecondition(null, null,
                CandyPrecondition.NO_DATE, sameSecond);
        passes(unmodifiedSince, true);
        fails(new CandyPrecondition(null, null, CandyPrecondition.NO_DATE, sameSecond - 1000), true);
    }

    @Test
    void entityTagConditionsTakePrecedenceOverDates() {
        // If-Match true + If-Unmodified-Since false => proceeds (S3 copy-source rule).
        passes(new CandyPrecondition(EntityTags.of(TAG), null, CandyPrecondition.NO_DATE,
                MODIFIED - 10_000), true);
        // If-None-Match false + If-Modified-Since true => fails.
        fails(new CandyPrecondition(null, EntityTags.of(TAG), MODIFIED - 10_000,
                CandyPrecondition.NO_DATE), true);
        // If-None-Match true + If-Modified-Since false => proceeds.
        passes(new CandyPrecondition(null, EntityTags.of(new ContentTag(1, 1)), MODIFIED + 10_000,
                CandyPrecondition.NO_DATE), true);
    }

    @Test
    void wireMessageRoundTripsTheAbsenceFlag() {
        PreconditionFailedException absent = new PreconditionFailedException(true, "x");
        assertThat(PreconditionFailedException.fromWire(absent.getMessage()).targetAbsent()).isTrue();
        PreconditionFailedException mismatch = new PreconditionFailedException(false, "y");
        assertThat(PreconditionFailedException.fromWire(mismatch.getMessage()).targetAbsent())
                .isFalse();
    }

    @Test
    void entityTagsRejectEmptyAndOversizedLists() {
        assertThatThrownBy(() -> new EntityTags(false, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        List<ContentTag> tooMany = java.util.Collections.nCopies(EntityTags.MAX_TAGS + 1, TAG);
        assertThatThrownBy(() -> new EntityTags(false, tooMany))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
