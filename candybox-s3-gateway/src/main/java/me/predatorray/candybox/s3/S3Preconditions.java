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

import static java.time.temporal.ChronoField.DAY_OF_MONTH;
import static java.time.temporal.ChronoField.HOUR_OF_DAY;
import static java.time.temporal.ChronoField.MINUTE_OF_HOUR;
import static java.time.temporal.ChronoField.MONTH_OF_YEAR;
import static java.time.temporal.ChronoField.OFFSET_SECONDS;
import static java.time.temporal.ChronoField.SECOND_OF_MINUTE;
import static java.time.temporal.ChronoField.YEAR;

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import me.predatorray.candybox.common.CandyPrecondition;

/**
 * S3 request preconditions (RFC 9110 §13): {@code If-Match}, {@code If-None-Match},
 * {@code If-Modified-Since} and {@code If-Unmodified-Since}, plus the CopyObject/UploadPartCopy
 * {@code x-amz-copy-source-if-*} forms. One set of rules applies to reads and writes:
 * {@code If-Match} uses strong comparison (a weak {@code W/} tag never matches),
 * {@code If-None-Match} weak comparison ({@code W/"x"} matches {@code "x"}), {@code *} matches any
 * existing object, an entity tag Candybox could not have produced never matches, hex digits
 * compare case-insensitively, dates are parsed by {@link #parseHttpDate} and compare at whole
 * seconds, and an invalid date is ignored (RFC 9110 §13.1.3, §13.1.4).
 *
 * <ul>
 *   <li><b>Reads</b> ({@link #evaluateRead}): GetObject/HeadObject evaluate in the gateway against
 *   the ETag and Last-Modified the response itself reports ({@link Etag#of(
 *   me.predatorray.candybox.client.CandyboxClient.CandyInfo)}).</li>
 *   <li><b>Writes</b> ({@link #destination}, {@link #copySource}, {@link #ifMatch}): the headers are
 *   translated into a {@link CandyPrecondition} that travels to the key's partition owner, which
 *   checks it against the live version atomically with the write, so concurrent writers going
 *   through different gateways cannot both pass a check (issue #242). Destination conditions are
 *   {@code If-Match}/{@code If-None-Match} on PutObject, CompleteMultipartUpload, CopyObject and
 *   DeleteObject; copy-source conditions are the four {@code x-amz-copy-source-if-*} headers.</li>
 * </ul>
 *
 * <p>{@link #evaluateRead} implements GetObject/HeadObject, in RFC order: {@code If-Match} (412 when
 * false; when present it replaces {@code If-Unmodified-Since}), else {@code If-Unmodified-Since}
 * (412 when modified after the date); then {@code If-None-Match} (304 when it matches; when present
 * it replaces {@code If-Modified-Since}), else {@code If-Modified-Since} (304 when not modified since
 * the date). This also gives S3's documented combinations: If-Match true with If-Unmodified-Since
 * false is 200, and If-None-Match false with If-Modified-Since true is 304 (S3's "false" for
 * If-None-Match means the ETag matched).
 *
 */
final class S3Preconditions {

    static final String IF_MATCH = "If-Match";
    static final String IF_NONE_MATCH = "If-None-Match";
    static final String IF_MODIFIED_SINCE = "If-Modified-Since";
    static final String IF_UNMODIFIED_SINCE = "If-Unmodified-Since";

    /** What a read should do once its preconditions are evaluated. */
    enum Outcome {
        /** Serve the object normally (200, or 206 for a range). */
        PROCEED,
        /** Answer 304 Not Modified, with the validators and no body. */
        NOT_MODIFIED
    }

    // IMF-fixdate (and the RFC 1123 / RFC 2822 forms clients send); the weekday is not checked.
    private static final DateTimeFormatter IMF_FIXDATE = DateTimeFormatter.RFC_1123_DATE_TIME
            .withResolverFields(YEAR, MONTH_OF_YEAR, DAY_OF_MONTH, HOUR_OF_DAY, MINUTE_OF_HOUR,
                    SECOND_OF_MINUTE, OFFSET_SECONDS);
    // Obsolete RFC 850 form, e.g. "Sunday, 06-Nov-94 08:49:37 GMT" (two-digit year from 1970).
    private static final DateTimeFormatter RFC_850 = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("EEEE, dd-MMM-")
            .appendValueReduced(YEAR, 2, 2, 1970)
            .appendPattern(" HH:mm:ss 'GMT'")
            .toFormatter(Locale.US)
            .withZone(ZoneOffset.UTC)
            .withResolverFields(YEAR, MONTH_OF_YEAR, DAY_OF_MONTH, HOUR_OF_DAY, MINUTE_OF_HOUR,
                    SECOND_OF_MINUTE);
    // Obsolete asctime form, e.g. "Sun Nov  6 08:49:37 1994".
    private static final DateTimeFormatter ASCTIME = DateTimeFormatter
            .ofPattern("EEE MMM ppd HH:mm:ss uuuu", Locale.US)
            .withZone(ZoneOffset.UTC)
            .withResolverFields(YEAR, MONTH_OF_YEAR, DAY_OF_MONTH, HOUR_OF_DAY, MINUTE_OF_HOUR,
                    SECOND_OF_MINUTE);

    private S3Preconditions() {
    }

    /**
     * Evaluates the read preconditions of a GetObject/HeadObject against the object's current ETag
     * and Last-Modified time.
     *
     * @param currentEtag        the object's ETag as the response reports it (quoted)
     * @param lastModifiedMillis the object's Last-Modified time; compared at one-second precision,
     *                           as the {@code Last-Modified} HTTP-date carries it
     * @return {@link Outcome#NOT_MODIFIED} for a 304, else {@link Outcome#PROCEED}
     * @throws S3Exception {@link S3ErrorCode#PRECONDITION_FAILED} (412) when If-Match or
     *                     If-Unmodified-Since does not hold
     */
    static Outcome evaluateRead(HttpHeaders headers, String currentEtag, long lastModifiedMillis) {
        long lastModifiedSeconds = Math.floorDiv(lastModifiedMillis, 1000L);
        String ifMatch = etagList(headers, HttpHeaderNames.IF_MATCH);
        if (ifMatch != null) {
            if (!etagListMatches(ifMatch, currentEtag, false)) {
                throw failed(IF_MATCH);
            }
        } else {
            Instant unmodifiedSince = dateHeader(headers, HttpHeaderNames.IF_UNMODIFIED_SINCE);
            if (unmodifiedSince != null && lastModifiedSeconds > unmodifiedSince.getEpochSecond()) {
                throw failed(IF_UNMODIFIED_SINCE);
            }
        }
        String ifNoneMatch = etagList(headers, HttpHeaderNames.IF_NONE_MATCH);
        if (ifNoneMatch != null) {
            return etagListMatches(ifNoneMatch, currentEtag, true) ? Outcome.NOT_MODIFIED
                    : Outcome.PROCEED;
        }
        Instant modifiedSince = dateHeader(headers, HttpHeaderNames.IF_MODIFIED_SINCE);
        if (modifiedSince != null && lastModifiedSeconds <= modifiedSince.getEpochSecond()) {
            return Outcome.NOT_MODIFIED;
        }
        return Outcome.PROCEED;
    }

    /** The 412 {@code PreconditionFailed} error naming the header whose condition did not hold. */
    static S3Exception failed(String condition) {
        return new S3Exception(S3ErrorCode.PRECONDITION_FAILED,
                S3ErrorCode.PRECONDITION_FAILED.defaultMessage(), null, condition);
    }

    /**
     * Whether an {@code If-Match}/{@code If-None-Match} field value ({@code *} or a comma-separated
     * list of entity-tags) matches the current ETag. {@code *} matches any existing object.
     * {@code weak} selects the weak comparison of {@code If-None-Match} ({@code W/"x"} matches
     * {@code "x"}); otherwise the strong comparison of {@code If-Match} applies, where a weak tag
     * never matches. Unquoted tags are accepted, as S3 does, and hex digits compare
     * case-insensitively, like the write-side {@link Etag#parseTag}.
     */
    static boolean etagListMatches(String fieldValue, String currentEtag, boolean weak) {
        String current = opaque(currentEtag);
        for (String raw : fieldValue.split(",")) {
            String tag = raw.trim();
            if (tag.isEmpty()) {
                continue;
            }
            if (tag.equals("*")) {
                return true;
            }
            if (tag.startsWith("W/")) {
                if (!weak) {
                    continue;
                }
                tag = tag.substring(2).trim();
            }
            if (opaque(tag).equalsIgnoreCase(current)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Parses an HTTP-date in any of the three RFC 9110 forms (IMF-fixdate, RFC 850, asctime),
     * returning {@code null} for an invalid value, which the caller must ignore.
     */
    static Instant parseHttpDate(String value) {
        if (value == null) {
            return null;
        }
        String v = value.trim();
        try {
            return OffsetDateTime.from(IMF_FIXDATE.parse(v)).toInstant();
        } catch (DateTimeException ignored) {
            // try the obsolete forms
        }
        for (DateTimeFormatter f : List.of(RFC_850, ASCTIME)) {
            try {
                TemporalAccessor parsed = f.parse(v);
                return ZonedDateTime.from(parsed).toInstant();
            } catch (DateTimeException ignored) {
                // try the next form
            }
        }
        return null;
    }

    // ---- writes: translated into a CandyPrecondition the partition owner evaluates ----------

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

    /**
     * An HTTP date ({@link #parseHttpDate}: any RFC 9110 form) in epoch millis, or
     * {@link CandyPrecondition#NO_DATE} if absent or invalid.
     */
    static long httpDate(String header) {
        if (header == null || header.isBlank()) {
            return CandyPrecondition.NO_DATE;
        }
        Instant parsed = parseHttpDate(header);
        return parsed == null ? CandyPrecondition.NO_DATE : parsed.toEpochMilli();
    }

    // ---- helpers ---------------------------------------------------------------------------

    /** The combined entity-tag list of a (possibly repeated) header, or null when absent or blank. */
    private static String etagList(HttpHeaders headers, CharSequence name) {
        List<String> values = headers.getAll(name);
        if (values.isEmpty()) {
            return null;
        }
        String joined = String.join(",", values);
        return joined.isBlank() ? null : joined;
    }

    /** A date header, or null when absent, repeated or not a valid HTTP-date (RFC 9110 §13.1.3/4). */
    private static Instant dateHeader(HttpHeaders headers, CharSequence name) {
        List<String> values = headers.getAll(name);
        return values.size() == 1 ? parseHttpDate(values.get(0)) : null;
    }

    private static String opaque(String etag) {
        String s = etag.trim();
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            s = s.substring(1, s.length() - 1);
        }
        return s;
    }
}
