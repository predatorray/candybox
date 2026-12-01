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
package me.predatorray.candybox.common.exception;

/**
 * A request precondition (S3 {@code If-Match}, {@code If-None-Match}, or a copy-source condition)
 * did not hold against the object version the owner resolved for the operation, so nothing was
 * written. {@link #targetAbsent()} tells an {@code If-Match} against a missing object apart from a
 * mismatch against a live one: S3 answers the first with 404 on PutObject.
 */
public class PreconditionFailedException extends CandyboxException {

    /** Wire message prefix for {@link #targetAbsent()} failures. */
    public static final String ABSENT = "ABSENT";
    /** Wire message prefix for every other failure. */
    public static final String MISMATCH = "MISMATCH";

    private final boolean targetAbsent;

    public PreconditionFailedException(boolean targetAbsent, String detail) {
        super((targetAbsent ? ABSENT : MISMATCH) + ": " + detail);
        this.targetAbsent = targetAbsent;
    }

    /** {@code true} when the precondition required an object that does not exist. */
    public boolean targetAbsent() {
        return targetAbsent;
    }

    /** Rebuilds the exception from a server error message produced by {@link #getMessage()}. */
    public static PreconditionFailedException fromWire(String message) {
        String m = message == null ? "" : message;
        boolean absent = m.startsWith(ABSENT + ":");
        int colon = m.indexOf(':');
        String detail = colon >= 0 ? m.substring(colon + 1).trim() : m;
        return new PreconditionFailedException(absent, detail);
    }
}
