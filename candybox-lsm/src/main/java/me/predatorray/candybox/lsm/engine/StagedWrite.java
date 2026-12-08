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
package me.predatorray.candybox.lsm.engine;

import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.lsm.syrup.SyrupManager;

/**
 * A Candy (or multipart part) whose bytes arrive in several calls: a staged write. Its chunks are
 * written to Syrups as they arrive ({@link BoxEngine#appendStaged}), outside any single request, and
 * nothing becomes visible until {@link BoxEngine#commitStagedPut} or
 * {@link BoxEngine#commitStagedPart} publishes it through the normal fenced WAL / manifest path. While
 * open, the write pins its Syrups (they count as referenced, like an in-flight put's open Syrup);
 * once committed or aborted they follow the usual liveness rules, so the bytes of an abandoned write
 * become orphans for GC.
 *
 * <p>Its chunks go to Syrups of its own ({@link SyrupManager#newStagedStream}), so it has one
 * segment per Syrup it fills however many appends it took and however other writes interleave.
 *
 * <p>Handles are bound to the engine that opened them: a new owner after handover never sees them,
 * and the bytes of a write lost that way are unreferenced, like those of a put that failed midway.
 */
public final class StagedWrite {

    final SyrupManager.Stream stream;
    final BoxEngine engine;
    private boolean done;

    StagedWrite(BoxEngine engine, SyrupManager.Stream stream) {
        this.engine = engine;
        this.stream = stream;
    }

    /** Bytes accepted so far. */
    public synchronized long length() {
        return stream.length();
    }

    /** Whether the write was committed, aborted or failed; no further call is accepted then. */
    public synchronized boolean isDone() {
        return done;
    }

    synchronized void markDone() {
        done = true;
    }

    synchronized void checkOpen() {
        if (done) {
            throw new ValidationException("The staged write is already committed or aborted");
        }
    }
}
