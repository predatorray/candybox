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
package me.predatorray.candybox.protocol;

/**
 * The wire opcodes. Requests in the 1–19 range, responses in 20+. {@code RESPONSE_BUSY} is the
 * dedicated retriable backpressure signal returned under write-stall.
 */
public enum Opcode {
    CREATE_NAMESPACE_BOX(60),
    NAMESPACE(61),
    RESPONSE_NAMESPACE(62),

    CREATE_BOX(1),
    DELETE_BOX(2),
    LIST_BOXES(3),
    HEAD_BOX(4),

    PUT_CANDY(10),
    GET_CANDY(11),
    HEAD_CANDY(12),
    DELETE_CANDY(13),
    LIST_CANDIES(14),
    COPY_CANDY(15),
    RENAME_CANDY(16),
    DELETE_RANGE(17),
    RANGE_GET_CANDY(18),
    CREATE_MULTIPART_UPLOAD(19),
    UPLOAD_PART(30),
    COMPLETE_MULTIPART_UPLOAD(31),
    ABORT_MULTIPART_UPLOAD(32),
    LIST_MULTIPART_UPLOADS(33),
    LIST_PARTS(34),
    UPLOAD_PART_COPY(35),
    BOX_INFO(36),
    GET_BOX_ACL(37),
    SET_BOX_ACL(38),
    GET_CANDY_ACL(39),
    /** Metadata-only locator rewrite replacing one object's owner/grants. */
    SET_CANDY_ACL(45),
    /** Metadata-only locator rewrite replacing one object's tag set (object tagging, #250). */
    SET_CANDY_TAGS(63),

    /** Relays a key's {@code CandyLocator} (via coordination) for a cross-partition zero-copy put. */
    GET_CANDY_LOCATOR(46),
    /** Like {@link #GET_CANDY_LOCATOR} but also records a source-side rename intent (cross-partition). */
    PREPARE_RENAME(47),
    /** Writes a destination Candy reusing a source partition's segments verbatim (zero byte copy). */
    ZERO_COPY_PUT(48),
    /** Finalizes a cross-partition rename: LWW-conditioned delete of the source key. */
    COMPLETE_RENAME(49),

    /**
     * Opens a streamed upload (a single PUT or one multipart part too large for one frame) on the
     * key's owner; the response names the stream. Added in 0.2 (#248): a node that predates
     * streaming does not know these opcodes and drops the connection, so a streamed upload fails
     * there rather than being misread. Small bodies keep using {@link #PUT_CANDY} /
     * {@link #UPLOAD_PART}.
     */
    STREAM_BEGIN(63),
    /** Appends the next bytes (at an explicit offset) to an open stream. */
    STREAM_APPEND(64),
    /** Publishes an open stream as its Candy or part; nothing is visible before it. */
    STREAM_COMMIT(65),
    /** Abandons an open stream; its bytes become garbage. */
    STREAM_ABORT(66),

    /** Selects the SASL mechanism for this connection; must precede {@link #SASL_AUTHENTICATE}. */
    SASL_HANDSHAKE(50),
    /** One step of the SASL exchange: an opaque, mechanism-defined client token. */
    SASL_AUTHENTICATE(51),

    RESPONSE_OK(20),
    RESPONSE_ERROR(21),
    RESPONSE_BUSY(22),
    RESPONSE_NOT_FOUND(23),
    RESPONSE_CANDY_DATA(24),
    RESPONSE_LIST(25),
    RESPONSE_HEAD(26),
    /** The target Box is owned by another node; the client should re-route (see routing, WS5). */
    RESPONSE_MOVED(27),
    RESPONSE_BOX_LIST(28),
    /**
     * The partition exists but no node currently serves it (an ownership handover gap). Retriable,
     * unlike {@link #RESPONSE_NOT_FOUND}.
     */
    RESPONSE_UNAVAILABLE(29),
    RESPONSE_CREATE_MULTIPART(40),
    RESPONSE_UPLOAD_PART(41),
    RESPONSE_LIST_MULTIPART_UPLOADS(42),
    RESPONSE_LIST_PARTS(43),
    RESPONSE_BOX_INFO(44),

    /**
     * Authentication failed, or a request arrived on a connection that has not authenticated.
     * Terminal — unlike {@link #RESPONSE_BUSY} the client must not retry with the same credentials.
     */
    RESPONSE_AUTH_FAILED(52),
    RESPONSE_SASL_HANDSHAKE(53),
    RESPONSE_SASL_AUTHENTICATE(54),
    /** Authenticated but not authorized for the operation (S3 AccessDenied / HTTP 403). */
    RESPONSE_ACCESS_DENIED(55),
    RESPONSE_BOX_ACL(56),
    RESPONSE_CANDY_ACL(57),
    /** The relay token (and source HLC) for a cross-partition zero-copy put. */
    RESPONSE_CANDY_LOCATOR(58),
    /** The id of a stream opened by {@link #STREAM_BEGIN}. */
    RESPONSE_STREAM_BEGIN(67);

    private final int code;

    Opcode(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static Opcode fromCode(int code) {
        for (Opcode op : values()) {
            if (op.code == code) {
                return op;
            }
        }
        throw new ProtocolException("Unknown opcode: " + code);
    }
}
