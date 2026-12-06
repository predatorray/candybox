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
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.exception.ValidationException;

/**
 * S3 object tagging on the gateway (#250): parsing the {@code x-amz-tagging} header and the
 * PutObjectTagging body into an {@link ObjectTags}, validated against the S3 limits.
 *
 * <p>Every invalid tag set (more than {@link ObjectTags#MAX_TAGS} tags, an empty or over-long key,
 * an over-long value, a duplicate key, a control character) is {@code 400 InvalidTag}, as Ceph RGW
 * and the ceph/s3-tests suite expect; AWS documents {@code BadRequest} for too many tags.
 */
final class S3Tagging {

    static final String HEADER = "x-amz-tagging";
    static final String DIRECTIVE_HEADER = "x-amz-tagging-directive";
    static final String COUNT_HEADER = "x-amz-tagging-count";

    private S3Tagging() {
    }

    /**
     * The tags of an {@code x-amz-tagging} header (URL query encoded: {@code k1=v1&k2=v2}, a key
     * without {@code =} has the empty value), or {@link ObjectTags#EMPTY} when absent or blank.
     */
    static ObjectTags fromHeader(HttpHeaders headers) {
        String header = headers.get(HEADER);
        if (header == null || header.isBlank()) {
            return ObjectTags.EMPTY;
        }
        Map<String, String> tags = new TreeMap<>();
        int count = 0;
        for (String pair : header.split("&", -1)) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String key = decode(eq < 0 ? pair : pair.substring(0, eq));
            String value = eq < 0 ? "" : decode(pair.substring(eq + 1));
            count++;
            if (tags.put(key, value) != null) {
                throw new S3Exception(S3ErrorCode.INVALID_TAG,
                        "Cannot provide multiple Tags with the same key");
            }
        }
        return validated(tags, count);
    }

    /** The tags of a PutObjectTagging body, validated. */
    static ObjectTags fromXml(byte[] body) {
        List<S3RequestXml.TagEntry> entries = S3RequestXml.parseTagging(body);
        Map<String, String> tags = new TreeMap<>();
        for (S3RequestXml.TagEntry entry : entries) {
            if (tags.put(entry.key(), entry.value()) != null) {
                throw new S3Exception(S3ErrorCode.INVALID_TAG,
                        "Cannot provide multiple Tags with the same key");
            }
        }
        return validated(tags, entries.size());
    }

    /**
     * {@code x-amz-tagging-directive}: {@code COPY} (the default) keeps the source's tags,
     * {@code REPLACE} takes the request's {@code x-amz-tagging}; anything else is
     * {@code 400 InvalidArgument}.
     */
    static boolean directiveIsReplace(HttpHeaders headers) {
        String directive = headers.get(DIRECTIVE_HEADER);
        if (directive == null || directive.isBlank() || directive.trim().equals("COPY")) {
            return false;
        }
        if (directive.trim().equals("REPLACE")) {
            return true;
        }
        throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Unknown tagging directive.");
    }

    private static ObjectTags validated(Map<String, String> tags, int count) {
        if (count > ObjectTags.MAX_TAGS) {
            throw new S3Exception(S3ErrorCode.INVALID_TAG,
                    "Object tags cannot be greater than " + ObjectTags.MAX_TAGS);
        }
        ObjectTags result = new ObjectTags(tags);
        try {
            result.validate();
        } catch (ValidationException e) {
            throw new S3Exception(S3ErrorCode.INVALID_TAG, e.getMessage(), e);
        }
        return result;
    }

    private static String decode(String component) {
        try {
            return URLDecoder.decode(component, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_TAG, "The x-amz-tagging header is not"
                    + " URL query encoded", e);
        }
    }
}
