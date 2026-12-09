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
package me.predatorray.candybox.server;

import java.util.Iterator;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import me.predatorray.candybox.common.Clock;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.exception.BusyException;
import me.predatorray.candybox.lsm.engine.BoxEngine;
import me.predatorray.candybox.lsm.engine.StagedWrite;
import me.predatorray.candybox.protocol.Message;

/**
 * The streamed uploads open on this node (#248): each one a {@link StagedWrite} on the engine of
 * the key's partition, addressed by a random id and bound to the Box, key and principal that opened
 * it. Bounded in number ({@link #maxOpen}, each buffering less than one Syrup chunk), and an upload
 * idle for {@link #idleTimeoutMillis} is aborted, so a client that vanishes mid-upload cannot pin
 * memory or Syrups for long. Streams live only in this process: a restart or ownership handover
 * loses them, and the client must start the upload again.
 */
final class StreamedUploads {

    /** Default cap on the streams open on a node; more are refused as retriable BUSY. */
    static final int DEFAULT_MAX_OPEN = 256;
    /** Default time after which a stream with no request is aborted. */
    static final long DEFAULT_IDLE_TIMEOUT_MILLIS = 5 * 60_000L;

    /** One open stream. Requests on it are serialized by synchronizing on it. */
    static final class Upload {
        final String id;
        final String box;
        final String key;
        final Principal principal;
        final BoxEngine engine;
        final StagedWrite write;
        final Message.StreamBeginRequest begin;
        final ObjectAcl acl;
        private volatile long lastActivityMillis;

        Upload(String id, Principal principal, BoxEngine engine, Message.StreamBeginRequest begin,
               ObjectAcl acl, long now) {
            this.id = id;
            this.box = begin.box();
            this.key = begin.key();
            this.principal = principal;
            this.engine = engine;
            this.write = engine.beginStagedWrite();
            this.begin = begin;
            this.acl = acl;
            this.lastActivityMillis = now;
        }

        boolean isPart() {
            return begin.uploadId() != null;
        }
    }

    private final ConcurrentMap<String, Upload> open = new ConcurrentHashMap<>();
    private final Clock clock;
    /** At most this many streams are open on a node ({@code streamed.uploads.max.open}). */
    private final int maxOpen;
    /** A stream with no request for this long is aborted ({@code streamed.uploads.idle.timeout.millis}). */
    private final long idleTimeoutMillis;
    private final java.util.concurrent.atomic.AtomicLong opened = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong expired = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong refused = new java.util.concurrent.atomic.AtomicLong();

    /** A metrics snapshot: streams open now, and opened / idle-expired / refused-as-BUSY totals. */
    record Stats(int open, long opened, long expired, long refused) {
    }

    Stats stats() {
        return new Stats(open.size(), opened.get(), expired.get(), refused.get());
    }

    StreamedUploads(Clock clock) {
        this(clock, DEFAULT_MAX_OPEN, DEFAULT_IDLE_TIMEOUT_MILLIS);
    }

    StreamedUploads(Clock clock, int maxOpen, long idleTimeoutMillis) {
        if (maxOpen < 1 || idleTimeoutMillis < 1) {
            throw new IllegalArgumentException("streamed upload limits must be positive");
        }
        this.clock = clock;
        this.maxOpen = maxOpen;
        this.idleTimeoutMillis = idleTimeoutMillis;
    }

    int maxOpen() {
        return maxOpen;
    }

    long idleTimeoutMillis() {
        return idleTimeoutMillis;
    }

    /** Opens a stream on {@code engine}; refused as BUSY when {@link #maxOpen} are open. */
    Upload open(Principal principal, BoxEngine engine, Message.StreamBeginRequest begin,
                ObjectAcl acl) {
        if (open.size() >= maxOpen) {
            expireIdle();
            if (open.size() >= maxOpen) {
                refused.incrementAndGet();
                throw new BusyException("Too many open upload streams on this node");
            }
        }
        Upload upload = new Upload(UUID.randomUUID().toString(), principal, engine, begin, acl,
                clock.currentTimeMillis());
        open.put(upload.id, upload);
        opened.incrementAndGet();
        return upload;
    }

    /**
     * The open stream {@code id}, if it was opened for this Box, key and principal; else null (an
     * unknown id and another caller's stream look the same).
     */
    Upload find(String id, String box, String key, Principal principal) {
        Upload upload = id == null ? null : open.get(id);
        if (upload == null || !upload.box.equals(box) || !upload.key.equals(key)
                || !upload.principal.equals(principal)) {
            return null;
        }
        upload.lastActivityMillis = clock.currentTimeMillis();
        return upload;
    }

    /** Forgets {@code upload} and aborts its staged write (its bytes become garbage). */
    void abort(Upload upload) {
        open.remove(upload.id, upload);
        upload.engine.abortStaged(upload.write);
    }

    /** Forgets {@code upload} without touching its write (the caller commits it). */
    void remove(Upload upload) {
        open.remove(upload.id, upload);
    }

    /**
     * Aborts the streams idle for longer than {@link #idleTimeoutMillis}; returns how many. Each
     * is aborted under its lock, so a request already working on it finishes first; the next one
     * finds the stream gone ({@code UnknownStream}).
     */
    int expireIdle() {
        long cutoff = clock.currentTimeMillis() - idleTimeoutMillis;
        int count = 0;
        for (Iterator<Map.Entry<String, Upload>> it = open.entrySet().iterator(); it.hasNext(); ) {
            Upload upload = it.next().getValue();
            if (upload.lastActivityMillis >= cutoff && !upload.write.isDone()) {
                continue;
            }
            synchronized (upload) {
                boolean idle = upload.lastActivityMillis < cutoff;
                if (idle || upload.write.isDone()) {
                    open.remove(upload.id, upload);
                    upload.engine.abortStaged(upload.write);
                    if (idle) {
                        count++;
                    }
                }
            }
        }
        expired.addAndGet(count);
        return count;
    }

    /** Aborts every open stream (node shutdown). */
    void abortAll() {
        for (Upload upload : open.values()) {
            abort(upload);
        }
    }

    int size() {
        return open.size();
    }
}
