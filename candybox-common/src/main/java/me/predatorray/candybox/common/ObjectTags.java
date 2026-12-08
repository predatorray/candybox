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

import java.util.Collections;
import java.util.TreeMap;
import java.util.Map;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.common.serial.BinaryReader;
import me.predatorray.candybox.common.serial.BinaryWriter;

/**
 * An object's S3 tag set (object tagging, #250): up to {@link #MAX_TAGS} key/value pairs with
 * unique keys, kept sorted by key (as Ceph RGW returns them).
 *
 * <p>Stored in a {@link CandyLocator} as a non-critical extension field (format v4, field 3), so a
 * reader that predates it keeps the field opaque and writes it back unchanged. The limits follow
 * S3: a key is 1 to {@link #MAX_KEY_LENGTH} and a value 0 to {@link #MAX_VALUE_LENGTH} Unicode
 * characters (code points), so a full tag set is at most 15 KiB of UTF-8.
 *
 * @param values tag key to value, sorted by key; never null, empty when none
 */
public record ObjectTags(Map<String, String> values) {

    /** Most tags an object may carry (S3). */
    public static final int MAX_TAGS = 10;
    /** Longest tag key, in Unicode characters (code points; S3). */
    public static final int MAX_KEY_LENGTH = 128;
    /** Longest tag value, in Unicode characters (code points; S3). */
    public static final int MAX_VALUE_LENGTH = 256;

    public static final ObjectTags EMPTY = new ObjectTags(Map.of());

    public ObjectTags {
        TreeMap<String, String> copy = new TreeMap<>();
        if (values != null) {
            for (Map.Entry<String, String> e : values.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    throw new IllegalArgumentException("tag keys and values must not be null");
                }
                copy.put(e.getKey(), e.getValue());
            }
        }
        values = Collections.unmodifiableMap(copy);
    }

    /** {@code null}-tolerant: a null argument is {@link #EMPTY}. */
    public static ObjectTags orEmpty(ObjectTags tags) {
        return tags == null ? EMPTY : tags;
    }

    public boolean isEmpty() {
        return values.isEmpty();
    }

    public int size() {
        return values.size();
    }

    /**
     * Checks the tag set a write would store, throwing {@link ValidationException} when it has
     * more than {@link #MAX_TAGS} tags, an empty or over-long key, an over-long value, or a key or
     * value with a control character other than tab (which no HTTP response could carry).
     */
    public void validate() {
        if (values.size() > MAX_TAGS) {
            throw new ValidationException("Object tags cannot be greater than " + MAX_TAGS);
        }
        for (Map.Entry<String, String> e : values.entrySet()) {
            String key = e.getKey();
            String value = e.getValue();
            if (key.isEmpty() || key.codePointCount(0, key.length()) > MAX_KEY_LENGTH) {
                throw new ValidationException("The TagKey must be 1 to " + MAX_KEY_LENGTH
                        + " characters long");
            }
            if (value.codePointCount(0, value.length()) > MAX_VALUE_LENGTH) {
                throw new ValidationException("The TagValue must be at most " + MAX_VALUE_LENGTH
                        + " characters long");
            }
            if (!ObjectHeaders.isValidHeaderValue(key) || !ObjectHeaders.isValidHeaderValue(value)) {
                throw new ValidationException("A tag key or value contains a control character");
            }
        }
    }

    /** Writes {@code varint count, {string key, string value}...} in key order. */
    public void writeTo(BinaryWriter w) {
        w.writeVarInt(values.size());
        for (Map.Entry<String, String> e : values.entrySet()) {
            w.writeString(e.getKey());
            w.writeString(e.getValue());
        }
    }

    /** Reads the {@link #writeTo} encoding, bounds-checking the count before allocating. */
    public static ObjectTags readFrom(BinaryReader r) {
        int count = r.readVarInt();
        if (count < 0 || count > r.remaining()) {
            throw new SerializationException("Invalid object tag count: " + count);
        }
        TreeMap<String, String> values = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            String key = r.readString();
            String value = r.readString();
            if (values.put(key, value) != null) {
                throw new SerializationException("Duplicate object tag: " + key);
            }
        }
        return values.isEmpty() ? EMPTY : new ObjectTags(values);
    }
}
