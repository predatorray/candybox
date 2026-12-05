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

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.common.serial.BinaryReader;
import me.predatorray.candybox.common.serial.BinaryWriter;

/**
 * The standard S3 object headers ("system metadata") a Candy is stored with, besides its content
 * type: {@code Cache-Control}, {@code Content-Disposition}, {@code Content-Encoding},
 * {@code Content-Language} and {@code Expires}. Keyed by lower-case header name, values kept
 * verbatim, sorted by name.
 *
 * <p>Stored in a {@link CandyLocator} as a non-critical extension field (format v4, field 2), so a
 * reader that predates it keeps the field opaque and writes it back unchanged. A reader accepts any
 * lower-case name here, so a later release can add a header without a new field; the S3 gateway
 * accepts and emits only {@link #STANDARD}.
 *
 * @param values header name (lower case) to value; never null, empty when none
 */
public record ObjectHeaders(Map<String, String> values) {

    public static final String CACHE_CONTROL = "cache-control";
    public static final String CONTENT_DISPOSITION = "content-disposition";
    public static final String CONTENT_ENCODING = "content-encoding";
    public static final String CONTENT_LANGUAGE = "content-language";
    public static final String EXPIRES = "expires";

    /** The headers the S3 gateway stores and returns, in name order. */
    public static final List<String> STANDARD = List.of(CACHE_CONTROL, CONTENT_DISPOSITION,
            CONTENT_ENCODING, CONTENT_LANGUAGE, EXPIRES);

    /**
     * Fixed cap on the UTF-8 bytes of all names and values together (8 KiB, the usual HTTP request
     * header budget), enforced by the client and authoritatively by the node, so the headers keep
     * the locator small. Not configurable and separate from the user-metadata limit.
     */
    public static final int MAX_BYTES = 8 * 1024;

    public static final ObjectHeaders EMPTY = new ObjectHeaders(Map.of());

    public ObjectHeaders {
        TreeMap<String, String> sorted = new TreeMap<>();
        if (values != null) {
            for (Map.Entry<String, String> e : values.entrySet()) {
                String name = e.getKey();
                if (name == null || name.isEmpty() || !name.equals(name.toLowerCase(Locale.ROOT))) {
                    throw new IllegalArgumentException("object header names must be non-empty and"
                            + " lower case: " + name);
                }
                if (e.getValue() == null) {
                    throw new IllegalArgumentException("object header " + name + " has no value");
                }
                sorted.put(name, e.getValue());
            }
        }
        values = Collections.unmodifiableMap(sorted);
    }

    /** {@code null}-tolerant: a null argument is {@link #EMPTY}. */
    public static ObjectHeaders orEmpty(ObjectHeaders headers) {
        return headers == null ? EMPTY : headers;
    }

    public boolean isEmpty() {
        return values.isEmpty();
    }

    /** The value of {@code name} (lower case), or {@code null}. */
    public String get(String name) {
        return values.get(name);
    }

    /** UTF-8 bytes of every name and value, the size {@link #MAX_BYTES} bounds. */
    public long byteSize() {
        long total = 0;
        for (Map.Entry<String, String> e : values.entrySet()) {
            total += e.getKey().getBytes(StandardCharsets.UTF_8).length;
            total += e.getValue().getBytes(StandardCharsets.UTF_8).length;
        }
        return total;
    }

    /**
     * Checks the headers a write would store: {@link LimitExceededException} when they exceed
     * {@link #MAX_BYTES}, {@link ValidationException} when a value contains a control character
     * other than horizontal tab (CR and LF included), which no HTTP response could carry.
     */
    public void validate() {
        long size = byteSize();
        if (size > MAX_BYTES) {
            throw new LimitExceededException("Object headers are " + size
                    + " bytes, exceed limit of " + MAX_BYTES);
        }
        for (Map.Entry<String, String> e : values.entrySet()) {
            if (!isValidHeaderValue(e.getValue())) {
                throw new ValidationException("Object header " + e.getKey()
                        + " contains a control character");
            }
        }
    }

    /** Whether {@code value} can be sent as an HTTP header value: no control character but tab. */
    public static boolean isValidHeaderValue(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 && c != '\t' || c == 0x7f) {
                return false;
            }
        }
        return true;
    }

    /** Writes {@code varint count, {string name, string value}...} in name order. */
    public void writeTo(BinaryWriter w) {
        w.writeVarInt(values.size());
        for (Map.Entry<String, String> e : values.entrySet()) {
            w.writeString(e.getKey());
            w.writeString(e.getValue());
        }
    }

    /** Reads the {@link #writeTo} encoding, bounds-checking the count before allocating. */
    public static ObjectHeaders readFrom(BinaryReader r) {
        int count = r.readVarInt();
        if (count < 0 || count > r.remaining()) {
            throw new SerializationException("Invalid object header count: " + count);
        }
        TreeMap<String, String> values = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            String name = r.readString();
            String value = r.readString();
            if (values.put(name, value) != null) {
                throw new SerializationException("Duplicate object header: " + name);
            }
        }
        try {
            return values.isEmpty() ? EMPTY : new ObjectHeaders(values);
        } catch (IllegalArgumentException e) {
            throw new SerializationException("Invalid object headers: " + e.getMessage(), e);
        }
    }
}
