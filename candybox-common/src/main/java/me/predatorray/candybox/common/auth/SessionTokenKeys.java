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

import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The cluster keys the S3 gateway seals its temporary-credential session tokens with. Every gateway
 * replica loads the same set (from the shared credentials file), so a token issued by one replica
 * verifies on any other without shared runtime state.
 *
 * <p>{@code activeKeyId} names the key new tokens are sealed under ({@code null}: none, so no new
 * tokens can be issued); every key in {@code keys} still opens tokens. Rotation therefore adds a key,
 * makes it active, and removes the old key once the longest session lifetime has passed. Removing a
 * key revokes every session sealed under it.
 *
 * @param activeKeyId the key id new tokens use, or {@code null}
 * @param keys        key id to raw key material (at least {@link #MIN_KEY_BYTES} bytes each)
 */
public record SessionTokenKeys(String activeKeyId, Map<String, byte[]> keys) {

    /** No keys: session tokens can be neither issued nor verified. */
    public static final SessionTokenKeys NONE = new SessionTokenKeys(null, Map.of());

    /** Minimum raw key length (256 bits). */
    public static final int MIN_KEY_BYTES = 32;

    private static final Pattern KEY_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    public SessionTokenKeys {
        Map<String, byte[]> copied = new java.util.LinkedHashMap<>();
        keys.forEach((id, key) -> copied.put(id, key.clone()));
        keys = Map.copyOf(copied);
        for (Map.Entry<String, byte[]> e : keys.entrySet()) {
            if (!KEY_ID.matcher(e.getKey()).matches()) {
                throw new IllegalArgumentException(
                        "session-token key id must match [A-Za-z0-9_-]{1,64}: " + e.getKey());
            }
            if (e.getValue().length < MIN_KEY_BYTES) {
                throw new IllegalArgumentException("session-token key '" + e.getKey()
                        + "' must be at least " + MIN_KEY_BYTES + " bytes");
            }
        }
        if (activeKeyId != null && !keys.containsKey(activeKeyId)) {
            throw new IllegalArgumentException(
                    "active session-token key '" + activeKeyId + "' is not defined");
        }
    }

    /** Key id to a copy of its key material (the record never hands out its own arrays). */
    @Override
    public Map<String, byte[]> keys() {
        Map<String, byte[]> copy = new java.util.LinkedHashMap<>();
        keys.forEach((id, key) -> copy.put(id, key.clone()));
        return copy;
    }

    /** The key material for {@code keyId}, if that key is (still) configured. */
    public Optional<byte[]> key(String keyId) {
        byte[] key = keys.get(keyId);
        return key == null ? Optional.empty() : Optional.of(key.clone());
    }

    /** Never renders key material. */
    @Override
    public String toString() {
        return "SessionTokenKeys[active=" + activeKeyId + ", ids=" + keys.keySet() + "]";
    }
}
