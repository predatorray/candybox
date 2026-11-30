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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** {@code x-amz-copy-source} is URL-encoded once by clients and must be decoded exactly once. */
class S3CopySourceTest {

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "b/a%2541|b|a%41",
        "/b/%F0%9F%99%80/x|b|🙀/x",
        "b/a+b|b|a+b",
        "b/a%20b|b|a b",
        "b/a%2Bb|b|a+b",
        "b/dir%2Fleaf|b|dir/leaf",
        "b/what%3Fnot|b|what?not",
        "b/%25F0%259F%2599%2580/%25F0%259F%2598%2580.parquet|b|%F0%9F%99%80/%F0%9F%98%80.parquet",
        "/photos/cat.txt|photos|cat.txt",
    })
    void decodesBucketAndKeyExactlyOnce(String header, String bucket, String key) {
        S3Handler.PathParts parts = S3Handler.parseCopySource(header);
        assertThat(parts.bucket()).isEqualTo(bucket);
        assertThat(parts.key()).isEqualTo(key);
    }

    @ParameterizedTest
    @ValueSource(strings = {"b/k?versionId=1", "/b/k?versionId=", "/b/k?versionId=nullx"})
    void versionIdIsNotImplemented(String header) {
        assertThatThrownBy(() -> S3Handler.parseCopySource(header))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.NOT_IMPLEMENTED));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/b/k%3Fx?versionId=null", "b/k%3Fx?versionId=null"})
    void nullVersionIdNamesTheLiveObject(String header) {
        S3Handler.PathParts parts = S3Handler.parseCopySource(header);
        assertThat(parts.bucket()).isEqualTo("b");
        assertThat(parts.key()).isEqualTo("k?x");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "/", "no-slash-here", "b/", "/b", "/b/", "//k", "b/k?foo=bar"})
    void malformedSourcesAreInvalidArgument(String header) {
        assertThatThrownBy(() -> S3Handler.parseCopySource(header))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.INVALID_ARGUMENT));
    }

    @Test
    void doesNotTreatEncodedSlashAsBucketSeparator() {
        S3Handler.PathParts parts = S3Handler.parseCopySource("b%2Fx/k");
        assertThat(parts.bucket()).isEqualTo("b/x");
        assertThat(parts.key()).isEqualTo("k");
    }
}
