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

import me.predatorray.candybox.common.namespace.NamespaceState;
import me.predatorray.candybox.common.namespace.NamespaceOperation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import me.predatorray.candybox.common.CandyPrecondition;
import java.util.Map;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.serial.BinaryReader;
import me.predatorray.candybox.common.serial.BinaryWriter;

/**
 * Serializes {@link Message}s to and from {@link Frame} payloads. Each message body is a versioned
 * binary record; the opcode in the frame header selects the decoder.
 */
public final class MessageCodec {

    private static final byte BODY_VERSION = 1;
    /** Body version of a range read / part copy carrying a minimum-source-size predicate. */
    private static final byte CONSTRAINED_SOURCE_VERSION = 2;
    /**
     * Body version of a request carrying a {@link CandyPrecondition} (conditional writes, #242):
     * the v1 fields, then (range read / part copy only) the minimum source size, then the
     * precondition(s). Only conditional requests use it, so a node that predates conditions
     * rejects them as an unsupported version instead of silently ignoring the condition.
     */
    private static final byte CONDITIONAL_VERSION = 3;
    /**
     * Body version of a copy carrying a metadata replacement (S3 metadata directive REPLACE, #247):
     * the v1 fields, then the precondition(s) exactly as in {@link #CONDITIONAL_VERSION} (written
     * even when they are none), then the replacement content type and user metadata. Only
     * {@code COPY_CANDY} and {@code ZERO_COPY_PUT} accept it and only replacing copies use it, so a
     * node that predates replacement rejects the copy as an unsupported version instead of
     * silently keeping the source's metadata.
     */
    private static final byte METADATA_REPLACE_VERSION = 4;
    /**
     * Body version of a request carrying standard object headers (#244): {@code PUT_CANDY} with
     * headers (its {@link #CONDITIONAL_VERSION} layout, then the headers), {@code
     * CREATE_MULTIPART_UPLOAD} with headers (its v1 layout, then the headers), and every replacing
     * copy, {@code COPY_CANDY} / {@code ZERO_COPY_PUT} (the {@link #METADATA_REPLACE_VERSION}
     * layout, then the replacement headers, possibly none). A replacing copy always uses it, so a
     * node that predates stored headers rejects it instead of keeping the source's headers (which
     * it preserves as an opaque locator field). Requests without headers keep their older body
     * versions, byte-identical to before.
     */
    private static final byte OBJECT_HEADERS_VERSION = 5;
    /** Opcodes that accept an {@link #OBJECT_HEADERS_VERSION} body. */
    private static final java.util.Set<Opcode> OBJECT_HEADERS_OPCODES = java.util.EnumSet.of(
            Opcode.PUT_CANDY, Opcode.CREATE_MULTIPART_UPLOAD, Opcode.COPY_CANDY,
            Opcode.ZERO_COPY_PUT);
    /**
     * Body version of a request carrying object tags (#250): {@code PUT_CANDY} and {@code
     * CREATE_MULTIPART_UPLOAD} with tags (their {@link #OBJECT_HEADERS_VERSION} layout, headers
     * always written, then the tags), and a copy replacing the source's tags ({@code COPY_CANDY} /
     * {@code ZERO_COPY_PUT} with {@code x-amz-tagging-directive: REPLACE}: the v1 fields, the
     * precondition(s), {@code bool} metadata replacement present [+ the replacement as in
     * {@link #OBJECT_HEADERS_VERSION}], then the replacement tags, possibly none). A node that
     * predates tags rejects it instead of dropping the tags or keeping the source's (which it
     * preserves as an opaque locator field). A streamed PUT's {@code STREAM_BEGIN} with tags also
     * uses it (its v1 layout, then the tags). Requests without tags keep their older versions.
     */
    private static final byte OBJECT_TAGS_VERSION = 6;
    /** Opcodes that accept a {@link #METADATA_REPLACE_VERSION} body. */
    private static final java.util.Set<Opcode> METADATA_REPLACE_OPCODES = java.util.EnumSet.of(
            Opcode.COPY_CANDY, Opcode.ZERO_COPY_PUT);
    /** Opcodes that accept a {@link #CONDITIONAL_VERSION} body. */
    private static final java.util.Set<Opcode> CONDITIONAL_OPCODES = java.util.EnumSet.of(
            Opcode.PUT_CANDY, Opcode.DELETE_CANDY, Opcode.COPY_CANDY,
            Opcode.COMPLETE_MULTIPART_UPLOAD, Opcode.ZERO_COPY_PUT, Opcode.GET_CANDY_LOCATOR,
            Opcode.UPLOAD_PART_COPY, Opcode.RANGE_GET_CANDY);

    private static NamespaceOperation namespaceOperation(int code) {
        var values = NamespaceOperation.values();
        if (code < 0 || code >= values.length) { throw new ProtocolException("Unknown namespace action"); }
        return values[code];
    }

    private static Message.NamespaceResponse decodeNamespaceResponse(BinaryReader r) {
        String outcome = r.readString();
        var state = r.readBoolean() ? new NamespaceState(
                r.readLong(), r.readLong(), r.readLong(), r.readLong(), r.readBoolean()) : null;
        return new Message.NamespaceResponse(outcome, state, r.readBytes(), readStrings(r), readNullable(r));
    }

    public Frame encode(Message message) {
        BinaryWriter w = new BinaryWriter(64);
        // Only requests carrying the new predicate need v2; native requests retain v1 encoding.
        boolean constrainedSource = message instanceof Message.RangeGetCandyRequest range
                && range.minSourceBytesExclusive() != 0
                || message instanceof Message.UploadPartCopyRequest copy
                && copy.minSourceBytesExclusive() != 0;
        Message.MetadataReplacement replacement = replacementOf(message);
        boolean withTags = carriesTags(message);
        boolean withHeaders = withTags || replacement != null || carriesHeaders(message);
        // A replacing copy (and a put with headers) always writes the precondition slots, so its
        // layout is one fixed shape.
        boolean conditional = isConditional(message) || withHeaders;
        w.writeByte(withTags ? OBJECT_TAGS_VERSION
                : withHeaders ? OBJECT_HEADERS_VERSION
                : conditional ? CONDITIONAL_VERSION
                : constrainedSource ? CONSTRAINED_SOURCE_VERSION : BODY_VERSION);
        if (message instanceof Message.CreateNamespaceBoxRequest m) {
            w.writeString(m.box()).writeVarInt(m.partitionCount());
        } else if (message instanceof Message.NamespaceRequest m) {
            w.writeString(m.box());
            writeNullable(w, m.address());
            w.writeByte(m.operation().ordinal());
            writeNullable(w, m.key());
            w.writeBytes(m.data() == null ? new byte[0] : m.data());
            w.writeLong(m.idleTtlMillis()).writeLong(m.expectedVersion()).writeVarInt(m.pageSize());
            writeNullable(w, m.cursor());
            w.writeVarInt(m.partition());
        } else if (message instanceof Message.NamespaceResponse m) {
            w.writeString(m.outcome()).writeBoolean(m.state() != null);
            if (m.state() != null) {
                var state = m.state();
                w.writeLong(state.version()).writeLong(state.createdAtMillis())
                        .writeLong(state.idleTtlMillis()).writeLong(state.expiresAtMillis())
                        .writeBoolean(state.retired());
            }
            w.writeBytes(m.data());
            writeStrings(w, m.keys());
            writeNullable(w, m.cursor());
        } else if (message instanceof Message.CreateBoxRequest m) {
            w.writeString(m.box());
            w.writeVarInt(m.partitionCount());
        } else if (message instanceof Message.BoxInfoRequest m) {
            w.writeString(m.box());
        } else if (message instanceof Message.DeleteBoxRequest m) {
            w.writeString(m.box());
            w.writeBoolean(m.force());
        } else if (message instanceof Message.ListBoxesRequest) {
            // no body
        } else if (message instanceof Message.HeadBoxRequest m) {
            w.writeString(m.box());
        } else if (message instanceof Message.PutCandyRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            writeNullable(w, m.contentType());
            writeMetadata(w, m.userMetadata());
            writeNullable(w, m.idempotencyToken());
            w.writeBytes(m.data() == null ? new byte[0] : m.data());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
            if (conditional) { writePrecondition(w, m.precondition()); }
            if (withHeaders) { m.headers().writeTo(w); }
            if (withTags) { m.tags().writeTo(w); }
        } else if (message instanceof Message.GetCandyRequest m) {
            writeBoxKey(w, m.box(), m.key());
        } else if (message instanceof Message.RangeGetCandyRequest m) {
            writeBoxKey(w, m.box(), m.key());
            w.writeLong(m.firstByte());
            w.writeLong(m.lastByte());
            if (constrainedSource || conditional) { w.writeLong(m.minSourceBytesExclusive()); }
            if (conditional) { writePrecondition(w, m.sourcePrecondition()); }
        } else if (message instanceof Message.HeadCandyRequest m) {
            writeBoxKey(w, m.box(), m.key());
        } else if (message instanceof Message.DeleteCandyRequest m) {
            writeBoxKey(w, m.box(), m.key());
            if (conditional) { writePrecondition(w, m.precondition()); }
        } else if (message instanceof Message.CopyCandyRequest m) {
            w.writeString(m.box());
            w.writeString(m.srcKey());
            w.writeString(m.dstKey());
            writeNullable(w, m.idempotencyToken());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
            if (conditional) {
                writePrecondition(w, m.precondition());
                writePrecondition(w, m.sourcePrecondition());
            }
            writeCopyReplacements(w, replacement, m.replacementTags());
        } else if (message instanceof Message.RenameCandyRequest m) {
            w.writeString(m.box());
            w.writeString(m.srcKey());
            w.writeString(m.dstKey());
            writeNullable(w, m.idempotencyToken());
        } else if (message instanceof Message.GetCandyLocatorRequest m) {
            writeBoxKey(w, m.box(), m.key());
            if (conditional) { writePrecondition(w, m.sourcePrecondition()); }
        } else if (message instanceof Message.PrepareRenameRequest m) {
            w.writeString(m.box());
            w.writeString(m.srcKey());
            w.writeString(m.dstKey());
            w.writeVarInt(m.dstPartition());
            w.writeString(m.renameToken());
        } else if (message instanceof Message.CandyLocatorResponse m) {
            w.writeString(m.relayToken());
            writeHlc(w, m.hlc());
        } else if (message instanceof Message.ZeroCopyPutRequest m) {
            w.writeString(m.box());
            w.writeString(m.dstKey());
            w.writeVarInt(m.srcPartition());
            w.writeString(m.relayToken());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
            writeNullable(w, m.idempotencyToken());
            if (conditional) { writePrecondition(w, m.precondition()); }
            writeCopyReplacements(w, replacement, m.replacementTags());
        } else if (message instanceof Message.CompleteRenameRequest m) {
            w.writeString(m.box());
            w.writeString(m.srcKey());
            w.writeVarInt(m.srcPartition());
            w.writeString(m.renameToken());
            writeNullableHlc(w, m.srcHlc());
        } else if (message instanceof Message.DeleteRangeRequest m) {
            w.writeString(m.box());
            w.writeVarInt(m.partition());
            writeNullable(w, m.prefix());
            writeNullable(w, m.startKey());
            writeNullable(w, m.endKey());
        } else if (message instanceof Message.CreateMultipartUploadRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            writeNullable(w, m.contentType());
            writeMetadata(w, m.userMetadata());
            if (withHeaders) { m.headers().writeTo(w); }
            if (withTags) { m.tags().writeTo(w); }
        } else if (message instanceof Message.UploadPartRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.uploadId());
            w.writeVarInt(m.partNumber());
            w.writeBytes(m.data() == null ? new byte[0] : m.data());
        } else if (message instanceof Message.StreamBeginRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            writeNullable(w, m.contentType());
            writeMetadata(w, m.userMetadata());
            writeNullable(w, m.idempotencyToken());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
            writePrecondition(w, m.precondition());
            writeNullable(w, m.uploadId());
            w.writeVarInt(m.partNumber());
            m.headers().writeTo(w);
            if (withTags) { m.tags().writeTo(w); }
        } else if (message instanceof Message.StreamBeginResponse m) {
            w.writeString(m.streamId());
        } else if (message instanceof Message.StreamAppendRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.streamId());
            w.writeVarLong(m.offset());
            w.writeBytes(m.data() == null ? new byte[0] : m.data());
        } else if (message instanceof Message.StreamCommitRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.streamId());
            w.writeVarLong(m.totalLength());
        } else if (message instanceof Message.StreamAbortRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.streamId());
        } else if (message instanceof Message.CompleteMultipartUploadRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.uploadId());
            w.writeVarInt(m.parts().size());
            for (Message.CompletedPart p : m.parts()) {
                w.writeVarInt(p.partNumber());
                w.writeInt(p.crc32c());
            }
            writeNullable(w, m.idempotencyToken());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
            if (conditional) { writePrecondition(w, m.precondition()); }
            // Trailing per-part ETag digest and stated CRC32C, after the (conditional-version)
            // precondition: older decoders stop before them.
            w.writeVarInt(m.parts().size());
            for (Message.CompletedPart p : m.parts()) {
                writeNullableMd5(w, p.md5Hex());
                w.writeBoolean(p.checksumCrc32c() != null);
                if (p.checksumCrc32c() != null) {
                    w.writeInt(p.checksumCrc32c());
                }
            }
        } else if (message instanceof Message.AbortMultipartUploadRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.uploadId());
        } else if (message instanceof Message.ListMultipartUploadsRequest m) {
            w.writeString(m.box());
            w.writeVarInt(m.partition());
            writeNullable(w, m.prefix());
            writeNullable(w, m.keyMarker());
            writeNullable(w, m.uploadIdMarker());
            w.writeVarInt(m.maxUploads());
        } else if (message instanceof Message.ListPartsRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.uploadId());
            w.writeVarInt(m.partNumberMarker());
            w.writeVarInt(m.maxParts());
        } else if (message instanceof Message.UploadPartCopyRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            w.writeString(m.uploadId());
            w.writeVarInt(m.partNumber());
            w.writeString(m.srcKey());
            w.writeLong(m.firstByte());
            w.writeLong(m.lastByte());
            if (constrainedSource || conditional) { w.writeLong(m.minSourceBytesExclusive()); }
            if (conditional) { writePrecondition(w, m.sourcePrecondition()); }
        } else if (message instanceof Message.CreateMultipartUploadResponse m) {
            w.writeString(m.uploadId());
        } else if (message instanceof Message.UploadPartResponse m) {
            w.writeInt(m.crc32c());
            w.writeVarLong(m.partLength());
            writeNullableMd5(w, m.md5Hex()); // trailing: older decoders ignore it
        } else if (message instanceof Message.ListMultipartUploadsResponse m) {
            w.writeVarInt(m.uploads().size());
            for (Message.InProgressUpload u : m.uploads()) {
                w.writeString(u.uploadId());
                w.writeString(u.key());
                w.writeVarLong(Math.max(0, u.createdAtMillis()));
            }
            writeNullable(w, m.nextKeyMarker());
            writeNullable(w, m.nextUploadIdMarker());
        } else if (message instanceof Message.ListPartsResponse m) {
            w.writeVarInt(m.parts().size());
            for (Message.UploadedPart p : m.parts()) {
                w.writeVarInt(p.partNumber());
                w.writeVarLong(p.partLength());
                w.writeInt(p.crc32c());
            }
            w.writeVarInt(m.nextPartNumberMarker());
            // Trailing per-part MD5s: older decoders stop before them and ignore the rest.
            w.writeVarInt(m.parts().size());
            for (Message.UploadedPart p : m.parts()) {
                writeNullableMd5(w, p.md5Hex());
            }
        } else if (message instanceof Message.ListCandiesRequest m) {
            w.writeString(m.box());
            w.writeVarInt(m.partition());
            writeNullable(w, m.prefix());
            writeNullable(w, m.startAfter());
            w.writeInt(m.maxKeys());
            writeNullable(w, m.startKey());
            writeNullable(w, m.endKey());
            w.writeBoolean(m.reverse());
            writeNullable(w, m.delimiter());
        } else if (message instanceof Message.OkResponse) {
            // no body
        } else if (message instanceof Message.ErrorResponse m) {
            w.writeString(m.errorType());
            w.writeString(m.message());
        } else if (message instanceof Message.BusyResponse m) {
            w.writeVarLong(Math.max(0, m.retryAfterMillis()));
        } else if (message instanceof Message.NotFoundResponse) {
            // no body
        } else if (message instanceof Message.CandyDataResponse m) {
            w.writeVarLong(m.contentLength());
            w.writeVarLong(m.totalLength());
            writeNullable(w, m.contentType());
            writeMetadata(w, m.userMetadata());
            w.writeInt(m.crc32c());
            w.writeBytes(m.data() == null ? new byte[0] : m.data());
        } else if (message instanceof Message.ListCandiesResponse m) {
            w.writeVarInt(m.entries().size());
            for (Message.ListedCandy e : m.entries()) {
                w.writeString(e.key());
                w.writeVarLong(e.contentLength());
                w.writeVarLong(Math.max(0, e.createdAtMillis()));
            }
            writeNullable(w, m.nextStartAfter());
            writeStrings(w, m.commonPrefixes());
            // Trailing per-row content tags: older decoders stop before them and ignore the rest.
            w.writeVarInt(m.entries().size());
            for (Message.ListedCandy e : m.entries()) {
                w.writeInt(e.crc32c());
                w.writeVarInt(Math.max(0, e.partCount()));
            }
            // A second trailing block of per-row stored ETags, after the content tags.
            w.writeVarInt(m.entries().size());
            for (Message.ListedCandy e : m.entries()) {
                writeNullableEtag(w, e.etag());
            }
        } else if (message instanceof Message.HeadCandyResponse m) {
            w.writeVarLong(m.contentLength());
            writeNullable(w, m.contentType());
            writeMetadata(w, m.userMetadata());
            w.writeInt(m.crc32c());
            w.writeVarLong(Math.max(0, m.createdAtMillis()));
            // Trailing part count: older decoders ignore it, and its absence decodes as 1.
            w.writeVarInt(Math.max(1, m.partCount()));
            // Trailing stored ETag: older decoders ignore it, and its absence decodes as none.
            writeNullableEtag(w, m.etag());
            // Trailing object headers, likewise optional.
            m.headers().writeTo(w);
            // Trailing object tags, likewise optional.
            m.tags().writeTo(w);
        } else if (message instanceof Message.MovedResponse m) {
            w.writeInt(m.ownerNodeId());
        } else if (message instanceof Message.UnavailableResponse m) {
            w.writeVarLong(Math.max(0, m.retryAfterMillis()));
        } else if (message instanceof Message.BoxInfoResponse m) {
            w.writeVarInt(m.partitionCount());
        } else if (message instanceof Message.ListBoxesResponse m) {
            w.writeVarInt(m.boxes().size());
            for (String box : m.boxes()) {
                w.writeString(box);
            }
        } else if (message instanceof Message.GetBoxAclRequest m) {
            w.writeString(m.box());
        } else if (message instanceof Message.SetBoxAclRequest m) {
            w.writeString(m.box());
            w.writeString(m.owner());
            w.writeVarInt(m.grants().size());
            for (String grant : m.grants()) {
                w.writeString(grant);
            }
        } else if (message instanceof Message.BoxAclResponse m) {
            w.writeString(m.owner());
            w.writeVarInt(m.grants().size());
            for (String grant : m.grants()) {
                w.writeString(grant);
            }
        } else if (message instanceof Message.AccessDeniedResponse m) {
            w.writeString(m.message());
        } else if (message instanceof Message.GetCandyAclRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
        } else if (message instanceof Message.SetCandyAclRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
        } else if (message instanceof Message.SetCandyTagsRequest m) {
            w.writeString(m.box());
            w.writeString(m.key());
            m.tags().writeTo(w);
        } else if (message instanceof Message.CandyAclResponse m) {
            writeNullable(w, m.owner());
            writeStrings(w, m.grants());
        } else if (message instanceof Message.SaslHandshakeRequest m) {
            w.writeString(m.mechanism());
        } else if (message instanceof Message.SaslHandshakeResponse m) {
            w.writeBoolean(m.ok());
            w.writeVarInt(m.enabledMechanisms().size());
            for (String mechanism : m.enabledMechanisms()) {
                w.writeString(mechanism);
            }
        } else if (message instanceof Message.SaslAuthenticateRequest m) {
            w.writeBytes(m.token() == null ? new byte[0] : m.token());
        } else if (message instanceof Message.SaslAuthenticateResponse m) {
            w.writeBoolean(m.complete());
            w.writeBytes(m.challenge() == null ? new byte[0] : m.challenge());
        } else if (message instanceof Message.AuthFailedResponse m) {
            w.writeString(m.message());
        } else {
            throw new ProtocolException("Unknown message type: " + message.getClass());
        }
        return new Frame(message.opcode(), w.toByteArray());
    }

    public Message decode(Frame frame) {
        BinaryReader r = new BinaryReader(frame.payload());
        int version = r.readByte();
        boolean accepted = version == BODY_VERSION
                || version == CONSTRAINED_SOURCE_VERSION && (frame.opcode() == Opcode.RANGE_GET_CANDY
                        || frame.opcode() == Opcode.UPLOAD_PART_COPY)
                || version == CONDITIONAL_VERSION && CONDITIONAL_OPCODES.contains(frame.opcode())
                || version == METADATA_REPLACE_VERSION
                        && METADATA_REPLACE_OPCODES.contains(frame.opcode())
                || version == OBJECT_HEADERS_VERSION
                        && OBJECT_HEADERS_OPCODES.contains(frame.opcode())
                || version == OBJECT_TAGS_VERSION
                        && (OBJECT_HEADERS_OPCODES.contains(frame.opcode())
                                || frame.opcode() == Opcode.STREAM_BEGIN);
        if (!accepted) {
            throw new ProtocolException("Unsupported message body version: " + version);
        }
        boolean withTags = version == OBJECT_TAGS_VERSION;
        boolean withHeaders = version == OBJECT_HEADERS_VERSION || withTags;
        boolean replacing = version == METADATA_REPLACE_VERSION
                || version == OBJECT_HEADERS_VERSION
                        && METADATA_REPLACE_OPCODES.contains(frame.opcode());
        boolean conditional = version == CONDITIONAL_VERSION || replacing || withHeaders;
        boolean sized = version == CONSTRAINED_SOURCE_VERSION || conditional;
        return switch (frame.opcode()) {
            case CREATE_NAMESPACE_BOX -> new Message.CreateNamespaceBoxRequest(r.readString(), r.readVarInt());
            case NAMESPACE -> new Message.NamespaceRequest(r.readString(), readNullable(r),
                    namespaceOperation(r.readByte()), readNullable(r), r.readBytes(),
                    r.readLong(), r.readLong(), r.readVarInt(), readNullable(r), r.readVarInt());
            case RESPONSE_NAMESPACE -> decodeNamespaceResponse(r);
            case CREATE_BOX -> new Message.CreateBoxRequest(r.readString(), r.readVarInt());
            case BOX_INFO -> new Message.BoxInfoRequest(r.readString());
            case DELETE_BOX -> new Message.DeleteBoxRequest(r.readString(), r.readBoolean());
            case LIST_BOXES -> new Message.ListBoxesRequest();
            case HEAD_BOX -> new Message.HeadBoxRequest(r.readString());
            case PUT_CANDY -> new Message.PutCandyRequest(r.readString(), r.readString(),
                    readNullable(r), readMetadata(r), readNullable(r), r.readBytes(),
                    readNullable(r), readStrings(r), readPrecondition(r, conditional),
                    readHeaders(r, withHeaders), readTags(r, withTags));
            case GET_CANDY -> new Message.GetCandyRequest(r.readString(), r.readString());
            case RANGE_GET_CANDY -> new Message.RangeGetCandyRequest(r.readString(), r.readString(),
                    r.readLong(), r.readLong(), sized ? r.readLong() : 0,
                    readPrecondition(r, conditional));
            case HEAD_CANDY -> new Message.HeadCandyRequest(r.readString(), r.readString());
            case DELETE_CANDY -> new Message.DeleteCandyRequest(r.readString(), r.readString(),
                    readPrecondition(r, conditional));
            case COPY_CANDY -> {
                Message.CopyCandyRequest base = new Message.CopyCandyRequest(r.readString(),
                        r.readString(), r.readString(), readNullable(r), readNullable(r),
                        readStrings(r), readPrecondition(r, conditional),
                        readPrecondition(r, conditional));
                Message.MetadataReplacement replacement = withTags
                        ? readReplacement(r, r.readBoolean(), true)
                        : readReplacement(r, replacing, withHeaders);
                yield new Message.CopyCandyRequest(base.box(), base.srcKey(), base.dstKey(),
                        base.idempotencyToken(), base.owner(), base.grants(), base.precondition(),
                        base.sourcePrecondition(), replacement,
                        withTags ? ObjectTags.readFrom(r) : null);
            }
            case RENAME_CANDY -> new Message.RenameCandyRequest(r.readString(), r.readString(),
                    r.readString(), readNullable(r));
            case GET_CANDY_LOCATOR -> new Message.GetCandyLocatorRequest(r.readString(),
                    r.readString(), readPrecondition(r, conditional));
            case PREPARE_RENAME -> new Message.PrepareRenameRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarInt(), r.readString());
            case RESPONSE_CANDY_LOCATOR -> new Message.CandyLocatorResponse(r.readString(),
                    readHlc(r));
            case ZERO_COPY_PUT -> {
                Message.ZeroCopyPutRequest base = new Message.ZeroCopyPutRequest(r.readString(),
                        r.readString(), r.readVarInt(), r.readString(), readNullable(r),
                        readStrings(r), readNullable(r), readPrecondition(r, conditional));
                Message.MetadataReplacement replacement = withTags
                        ? readReplacement(r, r.readBoolean(), true)
                        : readReplacement(r, replacing, withHeaders);
                yield new Message.ZeroCopyPutRequest(base.box(), base.dstKey(), base.srcPartition(),
                        base.relayToken(), base.owner(), base.grants(), base.idempotencyToken(),
                        base.precondition(), replacement, withTags ? ObjectTags.readFrom(r) : null);
            }
            case COMPLETE_RENAME -> new Message.CompleteRenameRequest(r.readString(), r.readString(),
                    r.readVarInt(), r.readString(), readNullableHlc(r));
            case DELETE_RANGE -> new Message.DeleteRangeRequest(r.readString(), r.readVarInt(),
                    readNullable(r), readNullable(r), readNullable(r));
            case LIST_CANDIES -> new Message.ListCandiesRequest(r.readString(), r.readVarInt(),
                    readNullable(r), readNullable(r), r.readInt(), readNullable(r), readNullable(r),
                    r.readBoolean(), r.hasRemaining() ? readNullable(r) : null); // 0.1 has no delimiter
            case CREATE_MULTIPART_UPLOAD -> new Message.CreateMultipartUploadRequest(r.readString(),
                    r.readString(), readNullable(r), readMetadata(r), readHeaders(r, withHeaders),
                    readTags(r, withTags));
            case UPLOAD_PART -> new Message.UploadPartRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarInt(), r.readBytes());
            case STREAM_BEGIN -> new Message.StreamBeginRequest(r.readString(), r.readString(),
                    readNullable(r), readMetadata(r), readNullable(r), readNullable(r),
                    readStrings(r), readPrecondition(r, true), readNullable(r), r.readVarInt(),
                    readHeaders(r, true), readTags(r, withTags));
            case RESPONSE_STREAM_BEGIN -> new Message.StreamBeginResponse(r.readString());
            case STREAM_APPEND -> new Message.StreamAppendRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarLong(), r.readBytes());
            case STREAM_COMMIT -> new Message.StreamCommitRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarLong());
            case STREAM_ABORT -> new Message.StreamAbortRequest(r.readString(), r.readString(),
                    r.readString());
            case COMPLETE_MULTIPART_UPLOAD -> decodeCompleteMultipart(r, conditional);
            case ABORT_MULTIPART_UPLOAD -> new Message.AbortMultipartUploadRequest(r.readString(),
                    r.readString(), r.readString());
            case LIST_MULTIPART_UPLOADS -> new Message.ListMultipartUploadsRequest(r.readString(),
                    r.readVarInt(), readNullable(r), readNullable(r), readNullable(r), r.readVarInt());
            case LIST_PARTS -> new Message.ListPartsRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarInt(), r.readVarInt());
            case UPLOAD_PART_COPY -> new Message.UploadPartCopyRequest(r.readString(), r.readString(),
                    r.readString(), r.readVarInt(), r.readString(), r.readLong(), r.readLong(),
                    sized ? r.readLong() : 0, readPrecondition(r, conditional));
            case RESPONSE_CREATE_MULTIPART -> new Message.CreateMultipartUploadResponse(r.readString());
            case RESPONSE_UPLOAD_PART -> new Message.UploadPartResponse(r.readInt(), r.readVarLong(),
                    r.hasRemaining() ? readNullableMd5(r) : null); // older nodes send no MD5
            case RESPONSE_LIST_MULTIPART_UPLOADS -> decodeListMultipart(r);
            case RESPONSE_LIST_PARTS -> decodeListParts(r);
            case RESPONSE_OK -> new Message.OkResponse();
            case RESPONSE_ERROR -> new Message.ErrorResponse(r.readString(), r.readString());
            case RESPONSE_BUSY -> new Message.BusyResponse(r.readVarLong());
            case RESPONSE_NOT_FOUND -> new Message.NotFoundResponse();
            case RESPONSE_CANDY_DATA -> new Message.CandyDataResponse(r.readVarLong(), r.readVarLong(),
                    readNullable(r), readMetadata(r), r.readInt(), r.readBytes());
            case RESPONSE_LIST -> decodeList(r);
            case RESPONSE_HEAD -> {
                Message.HeadCandyResponse head = new Message.HeadCandyResponse(r.readVarLong(),
                        readNullable(r), readMetadata(r), r.readInt(), r.readVarLong(),
                        r.hasRemaining() ? r.readVarInt() : 1, // older nodes send no part count
                        r.hasRemaining() ? readNullableEtag(r) : null, // ... and no stored ETag
                        r.hasRemaining() ? readHeaders(r, true) : null, // ... and no headers
                        r.hasRemaining() ? readTags(r, true) : null); // ... and no tags
                checkEtagParts(head.etag(), head.partCount());
                yield head;
            }
            case RESPONSE_MOVED -> new Message.MovedResponse(r.readInt());
            case RESPONSE_UNAVAILABLE -> new Message.UnavailableResponse(r.readVarLong());
            case RESPONSE_BOX_INFO -> new Message.BoxInfoResponse(r.readVarInt());
            case RESPONSE_BOX_LIST -> decodeBoxList(r);
            case GET_BOX_ACL -> new Message.GetBoxAclRequest(r.readString());
            case SET_BOX_ACL -> {
                String box = r.readString();
                String owner = r.readString();
                yield new Message.SetBoxAclRequest(box, owner, readStrings(r));
            }
            case RESPONSE_BOX_ACL -> {
                String owner = r.readString();
                yield new Message.BoxAclResponse(owner, readStrings(r));
            }
            case RESPONSE_ACCESS_DENIED -> new Message.AccessDeniedResponse(r.readString());
            case GET_CANDY_ACL -> new Message.GetCandyAclRequest(r.readString(), r.readString());
            case SET_CANDY_ACL -> {
                String box = r.readString();
                String key = r.readString();
                yield new Message.SetCandyAclRequest(box, key, readNullable(r), readStrings(r));
            }
            case SET_CANDY_TAGS -> new Message.SetCandyTagsRequest(r.readString(), r.readString(),
                    ObjectTags.readFrom(r));
            case RESPONSE_CANDY_ACL ->
                    new Message.CandyAclResponse(readNullable(r), readStrings(r));
            case SASL_HANDSHAKE -> new Message.SaslHandshakeRequest(r.readString());
            case RESPONSE_SASL_HANDSHAKE -> decodeSaslHandshakeResponse(r);
            case SASL_AUTHENTICATE -> new Message.SaslAuthenticateRequest(r.readBytes());
            case RESPONSE_SASL_AUTHENTICATE ->
                    new Message.SaslAuthenticateResponse(r.readBoolean(), r.readBytes());
            case RESPONSE_AUTH_FAILED -> new Message.AuthFailedResponse(r.readString());
        };
    }

    private static Message decodeSaslHandshakeResponse(BinaryReader r) {
        boolean ok = r.readBoolean();
        return new Message.SaslHandshakeResponse(ok, readStrings(r));
    }

    private static List<String> readStrings(BinaryReader r) {
        int count = r.readVarInt();
        List<String> strings = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            strings.add(r.readString());
        }
        return strings;
    }

    private static Message decodeBoxList(BinaryReader r) {
        int count = r.readVarInt();
        List<String> boxes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            boxes.add(r.readString());
        }
        return new Message.ListBoxesResponse(boxes);
    }

    private static Message decodeCompleteMultipart(BinaryReader r, boolean conditional) {
        String box = r.readString();
        String key = r.readString();
        String uploadId = r.readString();
        int count = r.readVarInt();
        List<Message.CompletedPart> parts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            parts.add(new Message.CompletedPart(r.readVarInt(), r.readInt()));
        }
        String idempotency = readNullable(r);
        String owner = readNullable(r);
        List<String> grants = readStrings(r);
        CandyPrecondition precondition = readPrecondition(r, conditional);
        if (r.hasRemaining()) { // older clients send no part ETag digests
            readTrailingCount(r, count, "Complete part digests");
            for (int i = 0; i < count; i++) {
                Message.CompletedPart p = parts.get(i);
                String md5 = readNullableMd5(r);
                Integer checksum = r.readBoolean() ? r.readInt() : null;
                parts.set(i, new Message.CompletedPart(p.partNumber(), p.crc32c(), md5, checksum));
            }
        }
        return new Message.CompleteMultipartUploadRequest(box, key, uploadId, parts, idempotency,
                owner, grants, precondition);
    }

    /** Whether {@code message} carries a precondition, so it must use {@link #CONDITIONAL_VERSION}. */
    private static boolean isConditional(Message message) {
        CandyPrecondition a = null;
        CandyPrecondition b = null;
        if (message instanceof Message.PutCandyRequest m) {
            a = m.precondition();
        } else if (message instanceof Message.DeleteCandyRequest m) {
            a = m.precondition();
        } else if (message instanceof Message.CopyCandyRequest m) {
            a = m.precondition();
            b = m.sourcePrecondition();
        } else if (message instanceof Message.CompleteMultipartUploadRequest m) {
            a = m.precondition();
        } else if (message instanceof Message.ZeroCopyPutRequest m) {
            a = m.precondition();
        } else if (message instanceof Message.GetCandyLocatorRequest m) {
            a = m.sourcePrecondition();
        } else if (message instanceof Message.UploadPartCopyRequest m) {
            a = m.sourcePrecondition();
        } else if (message instanceof Message.RangeGetCandyRequest m) {
            a = m.sourcePrecondition();
        }
        return a != null && !a.isNone() || b != null && !b.isNone();
    }

    private static Message.MetadataReplacement replacementOf(Message message) {
        if (message instanceof Message.CopyCandyRequest m) {
            return m.replacement();
        } else if (message instanceof Message.ZeroCopyPutRequest m) {
            return m.replacement();
        }
        return null;
    }

    /** Whether a put / multipart create carries object headers (and so needs body v5). */
    private static boolean carriesHeaders(Message message) {
        if (message instanceof Message.PutCandyRequest m) {
            return !m.headers().isEmpty();
        } else if (message instanceof Message.CreateMultipartUploadRequest m) {
            return !m.headers().isEmpty();
        }
        return false;
    }

    /** Whether a put / multipart create carries tags, or a copy replaces them (body v6). */
    private static boolean carriesTags(Message message) {
        if (message instanceof Message.PutCandyRequest m) {
            return !m.tags().isEmpty();
        } else if (message instanceof Message.CreateMultipartUploadRequest m) {
            return !m.tags().isEmpty();
        } else if (message instanceof Message.CopyCandyRequest m) {
            return m.replacementTags() != null;
        } else if (message instanceof Message.ZeroCopyPutRequest m) {
            return m.replacementTags() != null;
        } else if (message instanceof Message.StreamBeginRequest m) {
            return !m.tags().isEmpty();
        }
        return false;
    }

    /**
     * A copy's trailing replacements: in a v6 body (tags replaced) a presence flag, the optional
     * metadata replacement, then the tags; otherwise the v4/v5 replacement when present.
     */
    private static void writeCopyReplacements(BinaryWriter w, Message.MetadataReplacement replacement,
                                              ObjectTags tags) {
        if (tags != null) {
            w.writeBoolean(replacement != null);
            if (replacement != null) { writeReplacement(w, replacement); }
            tags.writeTo(w);
        } else if (replacement != null) {
            writeReplacement(w, replacement);
        }
    }

    private static ObjectTags readTags(BinaryReader r, boolean present) {
        return present ? ObjectTags.readFrom(r) : ObjectTags.EMPTY;
    }

    /** Writes a replacement; a v5 body (every replacing copy this codec writes) adds its headers. */
    private static void writeReplacement(BinaryWriter w, Message.MetadataReplacement replacement) {
        writeNullable(w, replacement.contentType());
        writeMetadata(w, replacement.userMetadata());
        replacement.headers().writeTo(w);
    }

    private static Message.MetadataReplacement readReplacement(BinaryReader r, boolean present,
                                                               boolean withHeaders) {
        return present ? new Message.MetadataReplacement(readNullable(r), readMetadata(r),
                readHeaders(r, withHeaders)) : null;
    }

    private static ObjectHeaders readHeaders(BinaryReader r, boolean present) {
        if (!present) {
            return ObjectHeaders.EMPTY;
        }
        try {
            return ObjectHeaders.readFrom(r);
        } catch (me.predatorray.candybox.common.exception.SerializationException e) {
            throw new ProtocolException(e.getMessage(), e);
        }
    }

    private static final int TAGS_ABSENT = 0;
    private static final int TAGS_ANY = 1;
    private static final int TAGS_LIST = 2;
    /**
     * The kind byte ahead of each listed tag: what the tag compares against. Kind 0 is the CRC32C
     * content tag ({@code crc32c} int + part-count varint); kind 1 is a stored MD5 ETag
     * ({@code bytes md5} of 16 bytes + multipart-count varint, 0 for a single PUT). Unknown kinds are
     * rejected, so a node that predates kind 1 rejects such a request (start gateways after nodes).
     */
    private static final int TAG_KIND_CRC32C = 0;
    private static final int TAG_KIND_MD5 = 1;

    /**
     * {@code ifMatch} and {@code ifNoneMatch} as entity-tag sets, then the two dates as raw longs
     * ({@link CandyPrecondition#NO_DATE} = absent).
     */
    private static void writePrecondition(BinaryWriter w, CandyPrecondition p) {
        CandyPrecondition c = CandyPrecondition.orNone(p);
        writeTags(w, c.ifMatch());
        writeTags(w, c.ifNoneMatch());
        w.writeLong(c.ifModifiedSinceMillis());
        w.writeLong(c.ifUnmodifiedSinceMillis());
    }

    private static void writeTags(BinaryWriter w, CandyPrecondition.EntityTags tags) {
        if (tags == null) {
            w.writeByte(TAGS_ABSENT);
        } else if (tags.any()) {
            w.writeByte(TAGS_ANY);
        } else {
            w.writeByte(TAGS_LIST);
            w.writeVarInt(tags.tags().size());
            for (CandyPrecondition.ContentTag t : tags.tags()) {
                if (t.isMd5()) {
                    w.writeByte(TAG_KIND_MD5);
                    w.writeBytes(ObjectEtag.fromHex(t.md5Hex()));
                } else {
                    w.writeByte(TAG_KIND_CRC32C);
                    w.writeInt(t.crc32c());
                }
                w.writeVarInt(t.partCount());
            }
        }
    }

    private static CandyPrecondition readPrecondition(BinaryReader r, boolean present) {
        if (!present) {
            return CandyPrecondition.NONE;
        }
        CandyPrecondition.EntityTags ifMatch = readTags(r);
        CandyPrecondition.EntityTags ifNoneMatch = readTags(r);
        return new CandyPrecondition(ifMatch, ifNoneMatch, r.readLong(), r.readLong());
    }

    private static CandyPrecondition.EntityTags readTags(BinaryReader r) {
        int kind = r.readByte();
        return switch (kind) {
            case TAGS_ABSENT -> null;
            case TAGS_ANY -> CandyPrecondition.EntityTags.ANY;
            case TAGS_LIST -> {
                int count = r.readVarInt();
                if (count < 1 || count > CandyPrecondition.EntityTags.MAX_TAGS) {
                    throw new ProtocolException("Invalid entity-tag count: " + count);
                }
                List<CandyPrecondition.ContentTag> tags = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    int tagKind = r.readByte();
                    if (tagKind == TAG_KIND_CRC32C) {
                        tags.add(new CandyPrecondition.ContentTag(r.readInt(), r.readVarInt()));
                    } else if (tagKind == TAG_KIND_MD5) {
                        byte[] md5 = r.readBytes();
                        if (md5.length != ObjectEtag.MD5_BYTES) {
                            throw new ProtocolException("MD5 entity tag has " + md5.length
                                    + " bytes, expected " + ObjectEtag.MD5_BYTES);
                        }
                        int multipartCount = r.readVarInt();
                        if (multipartCount < 0) {
                            throw new ProtocolException("Negative MD5 entity-tag part count");
                        }
                        tags.add(CandyPrecondition.ContentTag.md5(ObjectEtag.toHex(md5),
                                multipartCount));
                    } else {
                        throw new ProtocolException("Unsupported entity-tag kind: " + tagKind);
                    }
                }
                yield new CandyPrecondition.EntityTags(false, tags);
            }
            default -> throw new ProtocolException("Unknown entity-tag kind: " + kind);
        };
    }

    /** Reads a trailing per-row block's count, which must match the rows it annotates. */
    private static void readTrailingCount(BinaryReader r, int rows, String what) {
        int tagged = r.readVarInt();
        if (tagged != rows) {
            throw new ProtocolException(what + " (" + tagged + ") do not match the row count ("
                    + rows + ")");
        }
    }

    private static void writeNullableMd5(BinaryWriter w, String md5Hex) {
        w.writeBoolean(md5Hex != null);
        if (md5Hex != null) {
            w.writeBytes(ObjectEtag.fromHex(md5Hex));
        }
    }

    private static String readNullableMd5(BinaryReader r) {
        if (!r.readBoolean()) {
            return null;
        }
        byte[] md5 = r.readBytes();
        if (md5.length != ObjectEtag.MD5_BYTES) {
            throw new ProtocolException("MD5 digest has " + md5.length + " bytes, expected "
                    + ObjectEtag.MD5_BYTES);
        }
        return ObjectEtag.toHex(md5);
    }

    private static void writeNullableEtag(BinaryWriter w, ObjectEtag etag) {
        writeNullableMd5(w, etag == null ? null : etag.md5Hex());
        if (etag != null) {
            w.writeVarInt(etag.multipartCount());
        }
    }

    /** A multipart ETag names exactly the stored part count; anything else is a corrupt frame. */
    private static void checkEtagParts(ObjectEtag etag, int partCount) {
        if (etag != null && etag.isMultipart() && etag.multipartCount() != partCount) {
            throw new ProtocolException("ETag part count (" + etag.multipartCount()
                    + ") does not match the part count (" + partCount + ")");
        }
    }

    private static ObjectEtag readNullableEtag(BinaryReader r) {
        String md5 = readNullableMd5(r);
        if (md5 == null) {
            return null;
        }
        int multipartCount = r.readVarInt();
        if (multipartCount < 0) {
            throw new ProtocolException("Negative ETag part count");
        }
        return new ObjectEtag(md5, multipartCount);
    }

    private static void writeStrings(BinaryWriter w, List<String> strings) {
        List<String> list = strings == null ? List.of() : strings;
        w.writeVarInt(list.size());
        for (String s : list) {
            w.writeString(s);
        }
    }

    private static Message decodeListMultipart(BinaryReader r) {
        int count = r.readVarInt();
        List<Message.InProgressUpload> uploads = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            uploads.add(new Message.InProgressUpload(r.readString(), r.readString(), r.readVarLong()));
        }
        String nextKey = readNullable(r);
        String nextUploadId = readNullable(r);
        return new Message.ListMultipartUploadsResponse(uploads, nextKey, nextUploadId);
    }

    private static Message decodeListParts(BinaryReader r) {
        int count = r.readVarInt();
        List<Message.UploadedPart> parts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            parts.add(new Message.UploadedPart(r.readVarInt(), r.readVarLong(), r.readInt()));
        }
        int nextMarker = r.readVarInt();
        if (r.hasRemaining()) { // older nodes send no part MD5s
            readTrailingCount(r, count, "Part MD5s");
            for (int i = 0; i < count; i++) {
                Message.UploadedPart p = parts.get(i);
                parts.set(i, new Message.UploadedPart(p.partNumber(), p.partLength(), p.crc32c(),
                        readNullableMd5(r)));
            }
        }
        return new Message.ListPartsResponse(parts, nextMarker);
    }

    private static Message decodeList(BinaryReader r) {
        int count = r.readVarInt();
        List<Message.ListedCandy> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            entries.add(new Message.ListedCandy(r.readString(), r.readVarLong(), r.readVarLong()));
        }
        String next = readNullable(r);
        // A 0.1 node sends no common prefixes; older nodes send no per-row content tags.
        List<String> commonPrefixes = r.hasRemaining() ? readStrings(r) : List.of();
        if (r.hasRemaining()) {
            int tagged = r.readVarInt();
            if (tagged != count) {
                throw new ProtocolException("List content tags (" + tagged
                        + ") do not match the row count (" + count + ")");
            }
            for (int i = 0; i < count; i++) {
                Message.ListedCandy e = entries.get(i);
                entries.set(i, new Message.ListedCandy(e.key(), e.contentLength(),
                        e.createdAtMillis(), r.readInt(), r.readVarInt()));
            }
        }
        if (r.hasRemaining()) { // older nodes send no stored ETags
            readTrailingCount(r, count, "List ETags");
            for (int i = 0; i < count; i++) {
                Message.ListedCandy e = entries.get(i);
                ObjectEtag etag = readNullableEtag(r);
                checkEtagParts(etag, e.partCount());
                entries.set(i, new Message.ListedCandy(e.key(), e.contentLength(),
                        e.createdAtMillis(), e.crc32c(), e.partCount(), etag));
            }
        }
        return new Message.ListCandiesResponse(entries, next, commonPrefixes);
    }

    private static void writeHlc(BinaryWriter w, Hlc hlc) {
        w.writeVarLong(hlc.physicalMillis());
        w.writeVarInt(hlc.logicalCounter());
        w.writeInt(hlc.nodeId());
    }

    private static Hlc readHlc(BinaryReader r) {
        return new Hlc(r.readVarLong(), r.readVarInt(), r.readInt());
    }

    private static void writeNullableHlc(BinaryWriter w, Hlc hlc) {
        if (hlc == null) {
            w.writeBoolean(false);
        } else {
            w.writeBoolean(true);
            writeHlc(w, hlc);
        }
    }

    private static Hlc readNullableHlc(BinaryReader r) {
        return r.readBoolean() ? readHlc(r) : null;
    }

    private static void writeBoxKey(BinaryWriter w, String box, String key) {
        w.writeString(box);
        w.writeString(key);
    }

    private static void writeNullable(BinaryWriter w, String s) {
        if (s == null) {
            w.writeBoolean(false);
        } else {
            w.writeBoolean(true);
            w.writeString(s);
        }
    }

    private static String readNullable(BinaryReader r) {
        return r.readBoolean() ? r.readString() : null;
    }

    private static void writeMetadata(BinaryWriter w, Map<String, String> metadata) {
        Map<String, String> md = metadata == null ? Map.of() : metadata;
        w.writeVarInt(md.size());
        for (Map.Entry<String, String> e : md.entrySet()) {
            w.writeString(e.getKey());
            w.writeString(e.getValue());
        }
    }

    private static Map<String, String> readMetadata(BinaryReader r) {
        int count = r.readVarInt();
        Map<String, String> md = new LinkedHashMap<>(Math.max(4, count * 2));
        for (int i = 0; i < count; i++) {
            md.put(r.readString(), r.readString());
        }
        return md;
    }
}
