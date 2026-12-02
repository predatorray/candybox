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

import java.util.Arrays;
import java.util.HexFormat;

/**
 * A {@link CandyLocator} extension field this reader does not understand, kept as opaque bytes so a
 * metadata-only rewrite (an ACL change), a zero-copy copy or rename, or a cross-partition relay
 * writes it back unchanged instead of dropping it.
 *
 * <p>Only <em>non-critical</em> fields are kept: the locator format marks a field that readers must
 * understand with {@link #CRITICAL} in its tag, and a reader rejects an unknown critical field. A
 * non-critical field therefore has to stay valid whenever the locator's parts are reused unchanged
 * (it may describe the bytes, for example a stored checksum, but not, say, the key or the ACL).
 *
 * @param tag     the field's tag byte (1–255, without {@link #CRITICAL})
 * @param payload the field's encoded payload
 */
public record LocatorExtension(int tag, byte[] payload) {

    /** The tag bit that marks a field readers must understand. */
    public static final int CRITICAL = 0x80;

    public LocatorExtension {
        if (tag < 1 || tag > 0xff || (tag & CRITICAL) != 0) {
            throw new IllegalArgumentException("a preserved extension needs a non-critical tag in"
                    + " [1, 127], got " + tag);
        }
        payload = payload == null ? new byte[0] : payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LocatorExtension other && tag == other.tag
                && Arrays.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
        return 31 * tag + Arrays.hashCode(payload);
    }

    @Override
    public String toString() {
        return "LocatorExtension[tag=" + tag + ", payload=" + HexFormat.of().formatHex(payload) + "]";
    }
}
