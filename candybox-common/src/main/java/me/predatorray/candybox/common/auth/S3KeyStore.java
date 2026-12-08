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
package me.predatorray.candybox.common.auth;

import java.util.Optional;

/** Where the S3 gateway resolves access keys. {@link FileCredentialStore} implements it from the
 * same credentials file that holds the SASL users ({@code s3.key.<id>.secret} / {@code .principal}). */
public interface S3KeyStore {

    Optional<S3Key> s3Key(String accessKeyId);

    /** The keys that seal and open S3 session tokens (temporary credentials); none by default. */
    default SessionTokenKeys sessionTokenKeys() {
        return SessionTokenKeys.NONE;
    }
}
