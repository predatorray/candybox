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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpHeaders;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class S3PreconditionsTest {

    private static final String ETAG = "\"000000000000000000000000deadbeef\"";
    // Last-Modified 2026-01-02T03:04:05.678Z: compared at second precision.
    private static final long LAST_MODIFIED = Instant.parse("2026-01-02T03:04:05.678Z").toEpochMilli();
    private static final String AT = "Fri, 02 Jan 2026 03:04:05 GMT";
    private static final String BEFORE = "Fri, 02 Jan 2026 03:04:04 GMT";
    private static final String AFTER = "Fri, 02 Jan 2026 03:04:06 GMT";
    private static final String OTHER = "\"00000000000000000000000000000001\"";

    @Test
    void noPreconditionsProceed() {
        assertThat(eval(new DefaultHttpHeaders())).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @ParameterizedTest
    @ValueSource(strings = {ETAG, "*", "000000000000000000000000deadbeef",
        OTHER + ", " + ETAG, OTHER + " ,  " + ETAG})
    void ifMatchThatMatchesProceeds(String value) {
        assertThat(eval(h("If-Match", value))).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @ParameterizedTest
    @ValueSource(strings = {OTHER, "W/" + ETAG, "\"ABCORZ\""})
    void ifMatchThatDoesNotMatchFailsWith412(String value) {
        assertFailed(h("If-Match", value), "If-Match");
    }

    @ParameterizedTest
    @ValueSource(strings = {ETAG, "*", "W/" + ETAG, OTHER + "," + ETAG})
    void ifNoneMatchThatMatchesIsNotModified(String value) {
        assertThat(eval(h("If-None-Match", value))).isEqualTo(S3Preconditions.Outcome.NOT_MODIFIED);
    }

    @Test
    void ifNoneMatchThatDoesNotMatchProceeds() {
        assertThat(eval(h("If-None-Match", OTHER))).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        BEFORE + "|PROCEED",
        AT + "|NOT_MODIFIED",
        AFTER + "|NOT_MODIFIED",
    })
    void ifModifiedSinceComparesAtSecondPrecision(String date, S3Preconditions.Outcome expected) {
        assertThat(eval(h("If-Modified-Since", date))).isEqualTo(expected);
    }

    @Test
    void ifUnmodifiedSinceFailsOnlyWhenModifiedAfterTheDate() {
        assertFailed(h("If-Unmodified-Since", BEFORE), "If-Unmodified-Since");
        assertThat(eval(h("If-Unmodified-Since", AT))).isEqualTo(S3Preconditions.Outcome.PROCEED);
        assertThat(eval(h("If-Unmodified-Since", AFTER))).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @Test
    void ifMatchTrueOverridesAFalseIfUnmodifiedSince() {
        HttpHeaders headers = h("If-Match", ETAG).add("If-Unmodified-Since", BEFORE);
        assertThat(eval(headers)).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @Test
    void ifMatchFalseFailsEvenWithATrueIfUnmodifiedSince() {
        assertFailed(h("If-Match", OTHER).add("If-Unmodified-Since", AFTER), "If-Match");
    }

    @Test
    void ifNoneMatchFalseWithIfModifiedSinceTrueIsNotModified() {
        // S3: If-None-Match "false" (the ETag matched) wins over a true If-Modified-Since.
        HttpHeaders headers = h("If-None-Match", ETAG).add("If-Modified-Since", BEFORE);
        assertThat(eval(headers)).isEqualTo(S3Preconditions.Outcome.NOT_MODIFIED);
    }

    @Test
    void ifNoneMatchTrueOverridesANotModifiedIfModifiedSince() {
        HttpHeaders headers = h("If-None-Match", OTHER).add("If-Modified-Since", AFTER);
        assertThat(eval(headers)).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @Test
    void failedPreconditionBeatsNotModified() {
        assertFailed(h("If-Match", OTHER).add("If-None-Match", ETAG), "If-Match");
        assertFailed(h("If-Unmodified-Since", BEFORE).add("If-Modified-Since", AFTER),
                "If-Unmodified-Since");
    }

    @ParameterizedTest
    @ValueSource(strings = {"not a date", "2026-01-02T03:04:05Z", ""})
    void invalidDatesAreIgnored(String date) {
        assertThat(eval(h("If-Unmodified-Since", date).add("If-Modified-Since", date)))
                .isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @Test
    void repeatedDateHeaderIsIgnored() {
        HttpHeaders headers = h("If-Unmodified-Since", BEFORE).add("If-Unmodified-Since", BEFORE);
        assertThat(eval(headers)).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @Test
    void repeatedIfMatchHeadersFormOneList() {
        HttpHeaders headers = h("If-Match", OTHER).add("If-Match", ETAG);
        assertThat(eval(headers)).isEqualTo(S3Preconditions.Outcome.PROCEED);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "Sun, 06 Nov 1994 08:49:37 GMT",   // IMF-fixdate
        "Sunday, 06-Nov-94 08:49:37 GMT",  // RFC 850
        "Sun Nov  6 08:49:37 1994",        // asctime
        "Sun, 6 Nov 1994 08:49:37 +0000",  // RFC 2822 (e.g. chrono's to_rfc2822)
        "Mon, 06 Nov 1994 08:49:37 GMT",   // wrong weekday: the date still counts
    })
    void parsesAllHttpDateForms(String value) {
        assertThat(S3Preconditions.parseHttpDate(value))
                .isEqualTo(Instant.parse("1994-11-06T08:49:37Z"));
    }

    @Test
    void hexDigitsCompareCaseInsensitivelyLikeTheWritePath() {
        assertThat(eval(h("If-Match", ETAG.toUpperCase(java.util.Locale.ROOT))))
                .isEqualTo(S3Preconditions.Outcome.PROCEED);
        assertThat(Etag.parseTag(ETAG.toUpperCase(java.util.Locale.ROOT)))
                .isEqualTo(Etag.parseTag(ETAG));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
        "Mon, 06 Nov 1994 08:49:37 GMT",
    })
    void writeSideCopySourceDatesUseTheSameParser(String value) {
        assertThat(S3Preconditions.httpDate(value))
                .isEqualTo(Instant.parse("1994-11-06T08:49:37Z").toEpochMilli());
        assertThat(S3Preconditions.copySource(h("x-amz-copy-source-if-unmodified-since", value))
                .ifUnmodifiedSinceMillis())
                .isEqualTo(Instant.parse("1994-11-06T08:49:37Z").toEpochMilli());
    }

    @Test
    void invalidWriteSideDateIsIgnored() {
        assertThat(S3Preconditions.httpDate("not a date"))
                .isEqualTo(me.predatorray.candybox.common.CandyPrecondition.NO_DATE);
        assertThat(S3Preconditions.copySource(h("x-amz-copy-source-if-modified-since", "nope")))
                .isEqualTo(me.predatorray.candybox.common.CandyPrecondition.NONE);
    }

    @Test
    void multipartEtagMatchesOnlyWithItsPartCount() {
        String multipart = Etag.of(0xdeadbeef, 3);
        assertThat(S3Preconditions.etagListMatches(multipart, multipart, false)).isTrue();
        assertThat(S3Preconditions.etagListMatches(ETAG, multipart, false)).isFalse();
    }

    private static S3Preconditions.Outcome eval(HttpHeaders headers) {
        return S3Preconditions.evaluateRead(headers, ETAG, LAST_MODIFIED);
    }

    private static HttpHeaders h(String name, String value) {
        return new DefaultHttpHeaders().add(name, value);
    }

    private static void assertFailed(HttpHeaders headers, String condition) {
        assertThatThrownBy(() -> eval(headers))
                .isInstanceOfSatisfying(S3Exception.class, e -> {
                    assertThat(e.error()).isEqualTo(S3ErrorCode.PRECONDITION_FAILED);
                    assertThat(e.condition()).isEqualTo(condition);
                });
    }
}
