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

import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.Hlc;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;

/**
 * The typed protocol messages, mapped to/from {@link Frame}s by {@link MessageCodec}. A sealed
 * hierarchy so the codec's dispatch is exhaustive.
 *
 * <p>Phase 2 scaffold: these define the wire contract for the full v1 client API. Large-object
 * streaming (chunked PUT/GET bodies rather than the inlined {@code data} here) is TODO(phase-2);
 * the records carry inline bytes for now so small objects round-trip.
 */
public sealed interface Message {

    /**
     * Frame bytes reserved for everything but the inline {@code data} of a {@link PutCandyRequest}
     * or {@link CandyDataResponse}: key, content type, user metadata, ACL and length fields.
     */
    int INLINE_DATA_OVERHEAD_BYTES = 64 << 10;

    /** The largest inline {@code data} that fits in a frame of {@code maxFrameBytes}. */
    static int maxInlineDataBytes(int maxFrameBytes) {
        return Math.max(0, maxFrameBytes - INLINE_DATA_OVERHEAD_BYTES);
    }

    /** The opcode that identifies this message on the wire. */
    Opcode opcode();

    record CreateNamespaceBoxRequest(String box, int partitionCount) implements Message {
        public Opcode opcode() { return Opcode.CREATE_NAMESPACE_BOX; }
    }

    /** Address-routed operation. ENUMERATE uses explicit partition, others ignore it. */
    record NamespaceRequest(String box, String address,
            NamespaceOperation operation,
            String key, byte[] data, long idleTtlMillis, long expectedVersion,
            int pageSize, String cursor, int partition) implements Message {
        public Opcode opcode() { return Opcode.NAMESPACE; }
    }

    record NamespaceResponse(String outcome,
            NamespaceState state,
            byte[] data, List<String> keys, String cursor) implements Message {
        public Opcode opcode() { return Opcode.RESPONSE_NAMESPACE; }
    }

    // ---- Box admin requests ----------------------------------------------------------------

    /** Creates a Box. {@code partitionCount == 0} means "use the server's configured default". */
    record CreateBoxRequest(String box, int partitionCount) implements Message {
        public Opcode opcode() {
            return Opcode.CREATE_BOX;
        }

        /** Creates with the server's default partition count. */
        public CreateBoxRequest(String box) {
            this(box, 0);
        }
    }

    record DeleteBoxRequest(String box, boolean force) implements Message {
        public Opcode opcode() {
            return Opcode.DELETE_BOX;
        }
    }

    record ListBoxesRequest() implements Message {
        public Opcode opcode() {
            return Opcode.LIST_BOXES;
        }
    }

    record HeadBoxRequest(String box) implements Message {
        public Opcode opcode() {
            return Opcode.HEAD_BOX;
        }
    }

    /** Asks any node for a Box's descriptor (currently just its partition count). */
    record BoxInfoRequest(String box) implements Message {
        public Opcode opcode() {
            return Opcode.BOX_INFO;
        }
    }

    // ---- Candy requests --------------------------------------------------------------------

    /**
     * {@code owner}/{@code grants} stamp the object's ACL (locator v3). {@code owner} non-null is
     * only honored from super-principals (the S3 gateway writing on behalf of its authenticated
     * user); for everyone else the node stamps the connection's own principal.
     */
    record PutCandyRequest(String box, String key, String contentType,
                           Map<String, String> userMetadata, String idempotencyToken,
                           byte[] data, String owner, List<String> grants,
                           CandyPrecondition precondition, ObjectHeaders headers,
                           ObjectTags tags)
            implements Message {
        public PutCandyRequest {
            precondition = CandyPrecondition.orNone(precondition);
            headers = ObjectHeaders.orEmpty(headers);
            tags = ObjectTags.orEmpty(tags);
        }

        /** A put without object tags. */
        public PutCandyRequest(String box, String key, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               byte[] data, String owner, List<String> grants,
                               CandyPrecondition precondition, ObjectHeaders headers) {
            this(box, key, contentType, userMetadata, idempotencyToken, data, owner, grants,
                    precondition, headers, ObjectTags.EMPTY);
        }

        /** A put without standard object headers. */
        public PutCandyRequest(String box, String key, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               byte[] data, String owner, List<String> grants,
                               CandyPrecondition precondition) {
            this(box, key, contentType, userMetadata, idempotencyToken, data, owner, grants,
                    precondition, ObjectHeaders.EMPTY);
        }

        public Opcode opcode() {
            return Opcode.PUT_CANDY;
        }

        public PutCandyRequest(String box, String key, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               byte[] data, String owner, List<String> grants) {
            this(box, key, contentType, userMetadata, idempotencyToken, data, owner, grants,
                    CandyPrecondition.NONE);
        }

        public PutCandyRequest(String box, String key, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               byte[] data) {
            this(box, key, contentType, userMetadata, idempotencyToken, data, null, List.of());
        }
    }

    record GetCandyRequest(String box, String key) implements Message {
        public Opcode opcode() {
            return Opcode.GET_CANDY;
        }
    }

    /**
     * Range GET. The byte window is inclusive on both ends (S3 / HTTP {@code Range: bytes=A-B}
     * semantics). {@code lastByte == -1} means "to the end of the object" and is resolved by the
     * server; {@code firstByte == -1} means "the last {@code lastByte} bytes" (suffix range) and the
     * server resolves to {@code [contentLength - lastByte, contentLength - 1]}.
     */
    record RangeGetCandyRequest(String box, String key, long firstByte, long lastByte,
                                long minSourceBytesExclusive, CandyPrecondition sourcePrecondition)
            implements Message {
        public RangeGetCandyRequest {
            sourcePrecondition = CandyPrecondition.orNone(sourcePrecondition);
        }

        public RangeGetCandyRequest(String box, String key, long firstByte, long lastByte) {
            this(box, key, firstByte, lastByte, 0);
        }

        public RangeGetCandyRequest(String box, String key, long firstByte, long lastByte,
                                    long minSourceBytesExclusive) {
            this(box, key, firstByte, lastByte, minSourceBytesExclusive, CandyPrecondition.NONE);
        }

        public Opcode opcode() {
            return Opcode.RANGE_GET_CANDY;
        }
    }

    record HeadCandyRequest(String box, String key) implements Message {
        public Opcode opcode() {
            return Opcode.HEAD_CANDY;
        }
    }

    /** {@code precondition} is evaluated by the owner against the live version (If-Match). */
    record DeleteCandyRequest(String box, String key, CandyPrecondition precondition)
            implements Message {
        public DeleteCandyRequest {
            precondition = CandyPrecondition.orNone(precondition);
        }

        public DeleteCandyRequest(String box, String key) {
            this(box, key, CandyPrecondition.NONE);
        }

        public Opcode opcode() {
            return Opcode.DELETE_CANDY;
        }
    }

    /**
     * The content type, user metadata and standard object headers a copy stamps instead of the
     * source's (S3 {@code x-amz-metadata-directive: REPLACE}). {@code userMetadata} and
     * {@code headers} are never null; empty headers clear the source's.
     */
    record MetadataReplacement(String contentType, Map<String, String> userMetadata,
                               ObjectHeaders headers) {
        public MetadataReplacement {
            userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
            headers = ObjectHeaders.orEmpty(headers);
        }

        /** A replacement without object headers (it clears the source's). */
        public MetadataReplacement(String contentType, Map<String, String> userMetadata) {
            this(contentType, userMetadata, ObjectHeaders.EMPTY);
        }
    }

    /**
     * Owner/grants semantics as in {@link PutCandyRequest}: the copy belongs to the requester.
     * {@code precondition} applies to the destination, {@code sourcePrecondition} to the source
     * version that is copied. A non-null {@code replacement} replaces the source's content type
     * and user metadata; only such a copy may name its own source as {@code dstKey}.
     */
    record CopyCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken,
                            String owner, List<String> grants, CandyPrecondition precondition,
                            CandyPrecondition sourcePrecondition, MetadataReplacement replacement,
                            ObjectTags replacementTags)
            implements Message {
        public CopyCandyRequest {
            precondition = CandyPrecondition.orNone(precondition);
            sourcePrecondition = CandyPrecondition.orNone(sourcePrecondition);
        }

        /** A copy that keeps the source's tags. */
        public CopyCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken,
                                String owner, List<String> grants, CandyPrecondition precondition,
                                CandyPrecondition sourcePrecondition,
                                MetadataReplacement replacement) {
            this(box, srcKey, dstKey, idempotencyToken, owner, grants, precondition,
                    sourcePrecondition, replacement, null);
        }

        public CopyCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken,
                                String owner, List<String> grants, CandyPrecondition precondition,
                                CandyPrecondition sourcePrecondition) {
            this(box, srcKey, dstKey, idempotencyToken, owner, grants, precondition,
                    sourcePrecondition, null);
        }

        public Opcode opcode() {
            return Opcode.COPY_CANDY;
        }

        public CopyCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken,
                                String owner, List<String> grants) {
            this(box, srcKey, dstKey, idempotencyToken, owner, grants, CandyPrecondition.NONE,
                    CandyPrecondition.NONE);
        }

        public CopyCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken) {
            this(box, srcKey, dstKey, idempotencyToken, null, List.of());
        }
    }

    record RenameCandyRequest(String box, String srcKey, String dstKey, String idempotencyToken)
            implements Message {
        public Opcode opcode() {
            return Opcode.RENAME_CANDY;
        }
    }

    // ---- cross-partition zero-copy copy/rename ---------------------------------------------

    /**
     * Resolves {@code key}'s live {@link me.predatorray.candybox.common.CandyLocator} on the source
     * partition's owner and stashes it in coordination for a zero-copy {@link ZeroCopyPutRequest} on
     * the destination owner. Answered with a {@link CandyLocatorResponse} carrying the relay handle.
     */
    record GetCandyLocatorRequest(String box, String key, CandyPrecondition sourcePrecondition)
            implements Message {
        public GetCandyLocatorRequest {
            sourcePrecondition = CandyPrecondition.orNone(sourcePrecondition);
        }

        public GetCandyLocatorRequest(String box, String key) {
            this(box, key, CandyPrecondition.NONE);
        }

        public Opcode opcode() {
            return Opcode.GET_CANDY_LOCATOR;
        }
    }

    /**
     * Like {@link GetCandyLocatorRequest} but, on the source partition's owner, also records a durable
     * cross-partition rename intent ({@code renameToken}) keyed on the resolved source HLC, so the
     * owed source delete survives a crash/handover. Answered with a {@link CandyLocatorResponse}.
     */
    record PrepareRenameRequest(String box, String srcKey, String dstKey, int dstPartition,
                                String renameToken) implements Message {
        public Opcode opcode() {
            return Opcode.PREPARE_RENAME;
        }
    }

    /**
     * A handle to the source locator the source owner stashed in coordination. The locator itself
     * never round-trips through the client, so the destination owner can trust what it writes;
     * {@code hlc} is the source's LWW stamp (the rename's delete guard).
     */
    record CandyLocatorResponse(String relayToken, Hlc hlc) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_CANDY_LOCATOR;
        }
    }

    /**
     * Writes a destination Candy at {@code dstKey} reusing the parts of the source locator stashed
     * under {@code relayToken} by {@code srcPartition}'s owner — the cross-partition zero-copy put.
     * A relay made by {@link PrepareRenameRequest} turns this into the rename's destination step
     * (the source's owner/grants are kept and the completion marker is written); otherwise it is a
     * copy owned by the requester, stamped with {@code owner}/{@code grants} as a plain put would
     * be; a non-null {@code replacement} replaces the source's content type and user metadata
     * (a copy only, never a rename). A relay is deleted once its put succeeds, so retrying a put
     * whose response was lost fails as an unknown relay; restart from the locator request.
     * Answered with a {@link HeadCandyResponse}.
     */
    record ZeroCopyPutRequest(String box, String dstKey, int srcPartition, String relayToken,
                              String owner, List<String> grants, String idempotencyToken,
                              CandyPrecondition precondition, MetadataReplacement replacement,
                              ObjectTags replacementTags)
            implements Message {
        public ZeroCopyPutRequest {
            precondition = CandyPrecondition.orNone(precondition);
        }

        /** A zero-copy put that keeps the source's tags. */
        public ZeroCopyPutRequest(String box, String dstKey, int srcPartition, String relayToken,
                                  String owner, List<String> grants, String idempotencyToken,
                                  CandyPrecondition precondition, MetadataReplacement replacement) {
            this(box, dstKey, srcPartition, relayToken, owner, grants, idempotencyToken,
                    precondition, replacement, null);
        }

        public ZeroCopyPutRequest(String box, String dstKey, int srcPartition, String relayToken,
                                  String owner, List<String> grants, String idempotencyToken,
                                  CandyPrecondition precondition) {
            this(box, dstKey, srcPartition, relayToken, owner, grants, idempotencyToken,
                    precondition, null);
        }

        public ZeroCopyPutRequest(String box, String dstKey, int srcPartition, String relayToken,
                                  String owner, List<String> grants, String idempotencyToken) {
            this(box, dstKey, srcPartition, relayToken, owner, grants, idempotencyToken,
                    CandyPrecondition.NONE);
        }

        public Opcode opcode() {
            return Opcode.ZERO_COPY_PUT;
        }
    }

    /**
     * Finalizes a cross-partition rename on the source owner: an LWW-conditioned tombstone of
     * {@code srcKey} (only if its live HLC still equals {@code srcHlc}) plus clearing the intent and
     * the marker. Idempotent; answered with an {@link OkResponse}.
     */
    record CompleteRenameRequest(String box, String srcKey, int srcPartition, String renameToken,
                                 Hlc srcHlc) implements Message {
        public Opcode opcode() {
            return Opcode.COMPLETE_RENAME;
        }
    }

    /**
     * Deletes a key range with a single range tombstone <em>in one partition</em>; the client fans
     * the request out to every partition of the Box. Exactly one of: a {@code prefix}, or a
     * {@code [startKey, endKey)} window (either bound nullable). {@code prefix} non-null selects the
     * prefix form.
     */
    record DeleteRangeRequest(String box, int partition, String prefix, String startKey,
                              String endKey) implements Message {
        public Opcode opcode() {
            return Opcode.DELETE_RANGE;
        }
    }

    // ---- Multipart upload requests ---------------------------------------------------------

    /** {@code headers} are the standard object headers the completed object is stored with. */
    record CreateMultipartUploadRequest(String box, String key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers,
                                        ObjectTags tags)
            implements Message {
        public CreateMultipartUploadRequest {
            headers = ObjectHeaders.orEmpty(headers);
            tags = ObjectTags.orEmpty(tags);
        }

        public CreateMultipartUploadRequest(String box, String key, String contentType,
                                            Map<String, String> userMetadata,
                                            ObjectHeaders headers) {
            this(box, key, contentType, userMetadata, headers, ObjectTags.EMPTY);
        }

        public CreateMultipartUploadRequest(String box, String key, String contentType,
                                            Map<String, String> userMetadata) {
            this(box, key, contentType, userMetadata, ObjectHeaders.EMPTY);
        }

        public Opcode opcode() {
            return Opcode.CREATE_MULTIPART_UPLOAD;
        }
    }

    record UploadPartRequest(String box, String key, String uploadId, int partNumber, byte[] data)
            implements Message {
        public Opcode opcode() {
            return Opcode.UPLOAD_PART;
        }
    }

    // ---- streamed uploads (#248) ---------------------------------------------------------------

    /**
     * Opens a streamed upload of {@code key} on its owner. With a null {@code uploadId} the stream
     * becomes a single PUT of the Candy, taking {@code contentType} .. {@code precondition} exactly
     * like {@link PutCandyRequest} (the precondition is evaluated at commit). With an
     * {@code uploadId} it becomes part {@code partNumber} of that multipart upload, and the PUT
     * fields are ignored.
     */
    record StreamBeginRequest(String box, String key, String contentType,
                              Map<String, String> userMetadata, String idempotencyToken,
                              String owner, List<String> grants, CandyPrecondition precondition,
                              String uploadId, int partNumber, ObjectHeaders headers,
                              ObjectTags tags)
            implements Message {
        public StreamBeginRequest {
            headers = ObjectHeaders.orEmpty(headers);
            tags = ObjectTags.orEmpty(tags);
            userMetadata = userMetadata == null ? Map.of() : userMetadata;
            grants = grants == null ? List.of() : grants;
            precondition = CandyPrecondition.orNone(precondition);
        }

        /** A stream that becomes a single PUT of {@code key}. */
        public static StreamBeginRequest put(String box, String key, String contentType,
                                             Map<String, String> userMetadata,
                                             String idempotencyToken, String owner,
                                             List<String> grants, CandyPrecondition precondition) {
            return put(box, key, contentType, userMetadata, ObjectHeaders.EMPTY, idempotencyToken,
                    owner, grants, precondition);
        }

        /** A stream that becomes a single PUT of {@code key}, storing object {@code headers}. */
        public static StreamBeginRequest put(String box, String key, String contentType,
                                             Map<String, String> userMetadata,
                                             ObjectHeaders headers, String idempotencyToken,
                                             String owner, List<String> grants,
                                             CandyPrecondition precondition) {
            return put(box, key, contentType, userMetadata, headers, ObjectTags.EMPTY,
                    idempotencyToken, owner, grants, precondition);
        }

        /**
         * A stream that becomes a single PUT of {@code key}, storing object {@code headers} and
         * {@code tags}. With tags its body is v6, which nodes predating object tags reject.
         */
        public static StreamBeginRequest put(String box, String key, String contentType,
                                             Map<String, String> userMetadata,
                                             ObjectHeaders headers, ObjectTags tags,
                                             String idempotencyToken, String owner,
                                             List<String> grants, CandyPrecondition precondition) {
            return new StreamBeginRequest(box, key, contentType, userMetadata, idempotencyToken,
                    owner, grants, precondition, null, 0, headers, tags);
        }

        /** A stream that becomes part {@code partNumber} of upload {@code uploadId}. */
        public static StreamBeginRequest part(String box, String key, String uploadId,
                                              int partNumber) {
            return new StreamBeginRequest(box, key, null, Map.of(), null, null, List.of(),
                    CandyPrecondition.NONE, uploadId, partNumber, ObjectHeaders.EMPTY,
                    ObjectTags.EMPTY);
        }

        public Opcode opcode() {
            return Opcode.STREAM_BEGIN;
        }
    }

    record StreamBeginResponse(String streamId) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_STREAM_BEGIN;
        }
    }

    /**
     * The next bytes of an open stream. {@code offset} must equal the bytes the stream has
     * accepted so far, so a lost or replayed append fails the stream instead of corrupting it.
     */
    record StreamAppendRequest(String box, String key, String streamId, long offset, byte[] data)
            implements Message {
        public Opcode opcode() {
            return Opcode.STREAM_APPEND;
        }
    }

    /**
     * Publishes an open stream of exactly {@code totalLength} bytes. Answers {@link OkResponse} for
     * a PUT stream and {@link UploadPartResponse} for a part stream.
     */
    record StreamCommitRequest(String box, String key, String streamId, long totalLength)
            implements Message {
        public Opcode opcode() {
            return Opcode.STREAM_COMMIT;
        }
    }

    record StreamAbortRequest(String box, String key, String streamId) implements Message {
        public Opcode opcode() {
            return Opcode.STREAM_ABORT;
        }
    }

    /**
     * A part as named by the client in CompleteMultipartUpload: its number, the CRC32C its ETag
     * encodes, and the 32 hex digits of that ETag ({@code md5Hex}, nullable: an older client sends
     * only the CRC32C). The node matches an MD5 part ETag against the part's recorded MD5.
     * {@code checksumCrc32c} is the client's separately stated part CRC32C (nullable), which the
     * node checks against the recorded part.
     */
    record CompletedPart(int partNumber, int crc32c, String md5Hex, Integer checksumCrc32c) {
        public CompletedPart(int partNumber, int crc32c) {
            this(partNumber, crc32c, null);
        }

        public CompletedPart(int partNumber, int crc32c, String md5Hex) {
            this(partNumber, crc32c, md5Hex, null);
        }
    }

    /** Owner/grants semantics as in {@link PutCandyRequest}. */
    record CompleteMultipartUploadRequest(String box, String key, String uploadId,
                                          List<CompletedPart> parts, String idempotencyToken,
                                          String owner, List<String> grants,
                                          CandyPrecondition precondition) implements Message {
        public CompleteMultipartUploadRequest {
            precondition = CandyPrecondition.orNone(precondition);
        }

        public Opcode opcode() {
            return Opcode.COMPLETE_MULTIPART_UPLOAD;
        }

        public CompleteMultipartUploadRequest(String box, String key, String uploadId,
                                              List<CompletedPart> parts, String idempotencyToken,
                                              String owner, List<String> grants) {
            this(box, key, uploadId, parts, idempotencyToken, owner, grants,
                    CandyPrecondition.NONE);
        }

        public CompleteMultipartUploadRequest(String box, String key, String uploadId,
                                              List<CompletedPart> parts, String idempotencyToken) {
            this(box, key, uploadId, parts, idempotencyToken, null, List.of());
        }
    }

    record AbortMultipartUploadRequest(String box, String key, String uploadId) implements Message {
        public Opcode opcode() {
            return Opcode.ABORT_MULTIPART_UPLOAD;
        }
    }

    /**
     * Lists in-flight multipart uploads in one partition of a Box, narrowed by an optional key
     * prefix; the client fans out across partitions and merges.
     */
    record ListMultipartUploadsRequest(String box, int partition, String prefix, String keyMarker,
                                       String uploadIdMarker, int maxUploads) implements Message {
        public Opcode opcode() {
            return Opcode.LIST_MULTIPART_UPLOADS;
        }
    }

    /** Lists the parts recorded for one in-flight upload. */
    record ListPartsRequest(String box, String key, String uploadId, int partNumberMarker,
                            int maxParts) implements Message {
        public Opcode opcode() {
            return Opcode.LIST_PARTS;
        }
    }

    /**
     * Zero-copy server-side copy of a byte range of a live Candy into a part slot of an in-flight
     * upload. {@code firstByte} / {@code lastByte} follow the HTTP Range conventions
     * (inclusive on both ends; {@code -1} = open-ended).
     */
    record UploadPartCopyRequest(String box, String key, String uploadId, int partNumber,
                                 String srcKey, long firstByte, long lastByte,
                                 long minSourceBytesExclusive, CandyPrecondition sourcePrecondition)
            implements Message {
        public UploadPartCopyRequest {
            sourcePrecondition = CandyPrecondition.orNone(sourcePrecondition);
        }

        public UploadPartCopyRequest(String box, String key, String uploadId, int partNumber,
                                      String srcKey, long firstByte, long lastByte) {
            this(box, key, uploadId, partNumber, srcKey, firstByte, lastByte, 0);
        }

        public UploadPartCopyRequest(String box, String key, String uploadId, int partNumber,
                                     String srcKey, long firstByte, long lastByte,
                                     long minSourceBytesExclusive) {
            this(box, key, uploadId, partNumber, srcKey, firstByte, lastByte,
                    minSourceBytesExclusive, CandyPrecondition.NONE);
        }

        public Opcode opcode() {
            return Opcode.UPLOAD_PART_COPY;
        }
    }

    /**
     * Lists live Candies in one partition of a Box; the client fans out and merge-sorts pages. With a
     * {@code delimiter}, keys roll up into common prefixes that count toward {@code maxKeys}.
     */
    record ListCandiesRequest(String box, int partition, String prefix, String startAfter,
                              int maxKeys, String startKey, String endKey, boolean reverse,
                              String delimiter)
            implements Message {
        public Opcode opcode() {
            return Opcode.LIST_CANDIES;
        }

        public ListCandiesRequest(String box, int partition, String prefix, String startAfter,
                                  int maxKeys, String startKey, String endKey, boolean reverse) {
            this(box, partition, prefix, startAfter, maxKeys, startKey, endKey, reverse, null);
        }

        /** A plain forward prefix/startAfter listing of one partition. */
        public ListCandiesRequest(String box, int partition, String prefix, String startAfter,
                                  int maxKeys) {
            this(box, partition, prefix, startAfter, maxKeys, null, null, false);
        }
    }

    // ---- ACLs --------------------------------------------------------------------------------

    record GetBoxAclRequest(String box) implements Message {
        public Opcode opcode() {
            return Opcode.GET_BOX_ACL;
        }
    }

    /** Replaces the Box's ACL document. {@code grants} use the text form {@code grantee:OP[+OP]}. */
    record SetBoxAclRequest(String box, String owner, List<String> grants) implements Message {
        public Opcode opcode() {
            return Opcode.SET_BOX_ACL;
        }
    }

    record BoxAclResponse(String owner, List<String> grants) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_BOX_ACL;
        }
    }

    record GetCandyAclRequest(String box, String key) implements Message {
        public Opcode opcode() {
            return Opcode.GET_CANDY_ACL;
        }
    }

    /** Replaces one object's owner/grants ({@code owner} nullable = unowned). */
    record SetCandyAclRequest(String box, String key, String owner, List<String> grants)
            implements Message {
        public Opcode opcode() {
            return Opcode.SET_CANDY_ACL;
        }
    }

    /** {@code owner} is null for objects written before authorization existed. */
    /**
     * Metadata-only rewrite replacing one object's tag set (S3 PutObjectTagging; an empty
     * {@code tags} is DeleteObjectTagging). Answered with an {@link OkResponse}. A node that
     * predates object tags does not know this opcode and drops the connection, so the request
     * fails rather than silently succeeding.
     */
    record SetCandyTagsRequest(String box, String key, ObjectTags tags) implements Message {
        public SetCandyTagsRequest {
            tags = ObjectTags.orEmpty(tags);
        }

        public Opcode opcode() {
            return Opcode.SET_CANDY_TAGS;
        }
    }

    record CandyAclResponse(String owner, List<String> grants) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_CANDY_ACL;
        }
    }

    /** Authenticated but not authorized (maps to S3 AccessDenied / HTTP 403). */
    record AccessDeniedResponse(String message) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_ACCESS_DENIED;
        }
    }

    // ---- SASL authentication (see protocol.auth) ---------------------------------------------

    /** Selects the SASL mechanism for this connection. Must be the first request when the server
     * requires authentication; the SASL token exchange itself happens via
     * {@link SaslAuthenticateRequest}. */
    record SaslHandshakeRequest(String mechanism) implements Message {
        public Opcode opcode() {
            return Opcode.SASL_HANDSHAKE;
        }
    }

    /** {@code ok=false} ⇒ the requested mechanism is not enabled; {@code enabledMechanisms} lists
     * what the server accepts (also populated on success, for diagnostics). */
    record SaslHandshakeResponse(boolean ok, List<String> enabledMechanisms) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_SASL_HANDSHAKE;
        }
    }

    /** One opaque, mechanism-defined SASL client token. */
    record SaslAuthenticateRequest(byte[] token) implements Message {
        public Opcode opcode() {
            return Opcode.SASL_AUTHENTICATE;
        }
    }

    /** The server's SASL challenge; {@code complete=true} ends the exchange (the final
     * {@code challenge} — e.g. SCRAM's server signature — must still be evaluated by the client). */
    record SaslAuthenticateResponse(boolean complete, byte[] challenge) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_SASL_AUTHENTICATE;
        }
    }

    /** Terminal authentication failure (bad credentials, or a request before authenticating). */
    record AuthFailedResponse(String message) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_AUTH_FAILED;
        }
    }

    // ---- Responses -------------------------------------------------------------------------

    record OkResponse() implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_OK;
        }
    }

    record ErrorResponse(String errorType, String message) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_ERROR;
        }
    }

    /** Retriable backpressure signal (write-stall). */
    record BusyResponse(long retryAfterMillis) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_BUSY;
        }
    }

    record NotFoundResponse() implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_NOT_FOUND;
        }
    }

    /**
     * Candy bytes inlined in the response. {@code contentLength} is the bytes returned in {@code data}
     * (for a Range GET this is the slice length; for a full GET this is the whole object length and
     * equals {@code totalLength}). {@code totalLength} is always the whole object length so the
     * gateway can synthesize {@code Content-Range: bytes A-B/<totalLength>} on a 206 response.
     */
    record CandyDataResponse(long contentLength, long totalLength, String contentType,
                             Map<String, String> userMetadata, int crc32c, byte[] data)
            implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_CANDY_DATA;
        }

        /** Backward-compatible constructor for non-range responses (totalLength = contentLength). */
        public CandyDataResponse(long contentLength, String contentType,
                                 Map<String, String> userMetadata, int crc32c, byte[] data) {
            this(contentLength, contentLength, contentType, userMetadata, crc32c, data);
        }
    }

    /** {@code nextStartAfter} is the page's last row, a key or a common prefix. */
    record ListCandiesResponse(List<ListedCandy> entries, String nextStartAfter,
                               List<String> commonPrefixes) implements Message {
        public ListCandiesResponse {
            commonPrefixes = commonPrefixes == null ? List.of() : List.copyOf(commonPrefixes);
        }

        public Opcode opcode() {
            return Opcode.RESPONSE_LIST;
        }

        public ListCandiesResponse(List<ListedCandy> entries, String nextStartAfter) {
            this(entries, nextStartAfter, List.of());
        }
    }

    /**
     * One row in a {@link ListCandiesResponse}. {@code crc32c}/{@code partCount}/{@code etag} are
     * the row's content tag, part count and stored ETag, as in {@link HeadCandyResponse};
     * {@code partCount == 0} means the sending node predates them (no tag known).
     */
    record ListedCandy(String key, long contentLength, long createdAtMillis, int crc32c,
                       int partCount, ObjectEtag etag) {
        /** A row without a content tag ({@code partCount == 0}). */
        public ListedCandy(String key, long contentLength, long createdAtMillis) {
            this(key, contentLength, createdAtMillis, 0, 0);
        }

        /** A row without a stored ETag. */
        public ListedCandy(String key, long contentLength, long createdAtMillis, int crc32c,
                           int partCount) {
            this(key, contentLength, createdAtMillis, crc32c, partCount, null);
        }
    }

    /**
     * Candy metadata only (the {@code headCandy} response). {@code crc32c} is the content tag (the
     * whole-object CRC32C of a single-part Candy, the CRC32C of the part CRCs of a multipart one)
     * and {@code partCount} the stored part count; a node that predates the count sends none and
     * it decodes as {@code 1}. {@code etag} is the stored S3 ETag, {@code null} for a Candy written
     * before ETags were stored or from a node that predates them. {@code headers} are the stored
     * standard object headers (empty from a node that predates them).
     */
    record HeadCandyResponse(long contentLength, String contentType,
                             Map<String, String> userMetadata, int crc32c, long createdAtMillis,
                             int partCount, ObjectEtag etag, ObjectHeaders headers,
                             ObjectTags tags)
            implements Message {
        public HeadCandyResponse {
            headers = ObjectHeaders.orEmpty(headers);
            tags = ObjectTags.orEmpty(tags);
        }

        /** A head without object tags. */
        public HeadCandyResponse(long contentLength, String contentType,
                                 Map<String, String> userMetadata, int crc32c, long createdAtMillis,
                                 int partCount, ObjectEtag etag, ObjectHeaders headers) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, etag,
                    headers, ObjectTags.EMPTY);
        }

        public HeadCandyResponse(long contentLength, String contentType,
                                 Map<String, String> userMetadata, int crc32c, long createdAtMillis,
                                 int partCount, ObjectEtag etag) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, etag,
                    ObjectHeaders.EMPTY);
        }

        public HeadCandyResponse(long contentLength, String contentType,
                                 Map<String, String> userMetadata, int crc32c, long createdAtMillis) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, 1);
        }

        public HeadCandyResponse(long contentLength, String contentType,
                                 Map<String, String> userMetadata, int crc32c, long createdAtMillis,
                                 int partCount) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, null);
        }

        public Opcode opcode() {
            return Opcode.RESPONSE_HEAD;
        }
    }

    /** Tells the client which node owns the requested partition, so it can re-route. */
    record MovedResponse(int ownerNodeId) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_MOVED;
        }
    }

    /** The partition is momentarily unowned (handover gap); retry after re-resolving its owner. */
    record UnavailableResponse(long retryAfterMillis) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_UNAVAILABLE;
        }
    }

    /** A Box's descriptor: its (creation-time-fixed) partition count. */
    record BoxInfoResponse(int partitionCount) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_BOX_INFO;
        }
    }

    record ListBoxesResponse(List<String> boxes) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_BOX_LIST;
        }
    }

    // ---- Multipart upload responses --------------------------------------------------------

    record CreateMultipartUploadResponse(String uploadId) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_CREATE_MULTIPART;
        }
    }

    /** {@code md5Hex} is the part's MD5, {@code null} from a node that predates stored ETags. */
    record UploadPartResponse(int crc32c, long partLength, String md5Hex) implements Message {
        public UploadPartResponse(int crc32c, long partLength) {
            this(crc32c, partLength, null);
        }

        public Opcode opcode() {
            return Opcode.RESPONSE_UPLOAD_PART;
        }
    }

    /** One row in a {@link ListMultipartUploadsResponse}. */
    record InProgressUpload(String uploadId, String key, long createdAtMillis) {
    }

    record ListMultipartUploadsResponse(List<InProgressUpload> uploads, String nextKeyMarker,
                                        String nextUploadIdMarker) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_LIST_MULTIPART_UPLOADS;
        }
    }

    /** One row in a {@link ListPartsResponse}; {@code md5Hex} as in {@link UploadPartResponse}. */
    record UploadedPart(int partNumber, long partLength, int crc32c, String md5Hex) {
        public UploadedPart(int partNumber, long partLength, int crc32c) {
            this(partNumber, partLength, crc32c, null);
        }
    }

    record ListPartsResponse(List<UploadedPart> parts, int nextPartNumberMarker) implements Message {
        public Opcode opcode() {
            return Opcode.RESPONSE_LIST_PARTS;
        }
    }
}
