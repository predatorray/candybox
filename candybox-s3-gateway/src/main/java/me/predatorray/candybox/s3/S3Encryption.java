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
import java.util.Locale;
import java.util.Set;
import me.predatorray.candybox.s3.S3Router.S3Action;

/**
 * Server-side encryption request headers. The gateway does not implement SSE, so a request that
 * asks for it is rejected before anything is stored. Silently dropping the headers would return
 * 200 to a client that then believes its data is encrypted at rest.
 *
 * <ul>
 *   <li>SSE-S3 / SSE-KMS ({@code x-amz-server-side-encryption: AES256 | aws:kms | aws:kms:dsse},
 *       and the {@code -aws-kms-key-id}, {@code -context} and {@code -bucket-key-enabled}
 *       companions) on PutObject, CopyObject and CreateMultipartUpload: {@code 501 NotImplemented}.
 *       An unknown algorithm value is {@code 400 InvalidArgument}, as in S3.</li>
 *   <li>SSE-C ({@code x-amz-server-side-encryption-customer-*} and, on copies,
 *       {@code x-amz-copy-source-server-side-encryption-customer-*}) on any object read or write:
 *       {@code 400 InvalidArgument}. No object can have been written with a customer key, and a
 *       read that supplies one must not appear to succeed.</li>
 * </ul>
 */
final class S3Encryption {

    static final String SSE = "x-amz-server-side-encryption";
    static final String SSE_CUSTOMER_PREFIX = "x-amz-server-side-encryption-customer-";
    static final String COPY_SOURCE_SSE_CUSTOMER_PREFIX =
            "x-amz-copy-source-server-side-encryption-customer-";

    private static final Set<String> SSE_ALGORITHMS = Set.of("AES256", "aws:kms", "aws:kms:dsse");

    /** Actions that create object data and so accept the SSE-S3 / SSE-KMS request headers. */
    private static final Set<S3Action> SSE_WRITE_ACTIONS =
            Set.of(S3Action.PUT_OBJECT, S3Action.CREATE_MULTIPART_UPLOAD);

    /** Actions that accept SSE-C headers (object reads and writes, including copies). */
    private static final Set<S3Action> SSE_C_ACTIONS = Set.of(S3Action.PUT_OBJECT,
            S3Action.GET_OBJECT, S3Action.HEAD_OBJECT, S3Action.CREATE_MULTIPART_UPLOAD,
            S3Action.UPLOAD_PART, S3Action.COMPLETE_MULTIPART_UPLOAD);

    private S3Encryption() {
    }

    /** Throws if {@code headers} request server-side encryption for {@code action}. */
    static void rejectUnsupported(S3Action action, HttpHeaders headers) {
        if (SSE_C_ACTIONS.contains(action)) {
            for (String name : headers.names()) {
                String lower = name.toLowerCase(Locale.ROOT);
                if (lower.startsWith(SSE_CUSTOMER_PREFIX)
                        || lower.startsWith(COPY_SOURCE_SSE_CUSTOMER_PREFIX)) {
                    throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                            "Server-side encryption with customer-provided keys (SSE-C) is not "
                                    + "supported; header " + lower + " was rejected");
                }
            }
        }
        if (!SSE_WRITE_ACTIONS.contains(action)) {
            return;
        }
        String algorithm = headers.get(SSE);
        if (algorithm != null && !SSE_ALGORITHMS.contains(algorithm.trim())) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                    "Unknown " + SSE + " value; expected AES256, aws:kms or aws:kms:dsse");
        }
        for (String name : headers.names()) {
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.equals(SSE) || lower.startsWith(SSE + "-")) {
                throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                        "Server-side encryption is not supported; header " + lower
                                + " was rejected and nothing was stored");
            }
        }
    }
}
