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
package me.predatorray.candybox.s3;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import me.predatorray.candybox.client.CandyboxClient.CandyInfo;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.client.CandyboxClient.Listing;
import me.predatorray.candybox.client.CandyboxClient.MultipartListing;
import me.predatorray.candybox.client.CandyboxClient.PartListing;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.client.CandyboxClient.RangeBytes;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.ObjectAcl;

/**
 * The narrow seam the gateway's request handling depends on, exactly the subset of the Candybox client
 * API the S3 surface needs. Production wires {@link CandyboxClientStore} (over the real
 * {@code CandyboxClient}); unit tests pass a hand-written in-memory fake, so the Netty handler can be
 * exercised with {@code EmbeddedChannel} and no sockets. Methods throw the Candybox exception hierarchy,
 * which {@link ErrorMapper} translates to S3 errors.
 */
interface CandyStore {

    void createBox(String box);

    void deleteBox(String box);

    boolean headBox(String box);

    List<String> listBoxes();

    void putCandy(String box, String key, byte[] data, String contentType,
                  Map<String, String> userMetadata);

    /** {@code putCandy} stamping owner/grants (grants in the text form {@code grantee:OP[+OP...]});
     * the default ignores them so auth-unaware fakes keep working. */
    default void putCandy(String box, String key, byte[] data, String contentType,
                          Map<String, String> userMetadata, String owner, List<String> grants) {
        putCandy(box, key, data, contentType, userMetadata);
    }

    /**
     * Conditional put: {@code precondition} is evaluated by the key's owner atomically with the
     * write. A store that cannot enforce a precondition must fail rather than ignore it.
     */
    default void putCandy(String box, String key, byte[] data, String contentType,
                          Map<String, String> userMetadata, String owner, List<String> grants,
                          CandyPrecondition precondition) {
        requireUnconditional(precondition);
        putCandy(box, key, data, contentType, userMetadata, owner, grants);
    }

    /**
     * Conditional put also storing the standard object {@code headers}. A store that cannot store
     * headers rejects a put that carries some rather than silently dropping them.
     */
    default void putCandy(String box, String key, byte[] data, String contentType,
                          Map<String, String> userMetadata, ObjectHeaders headers, String owner,
                          List<String> grants, CandyPrecondition precondition) {
        requireNoHeaders(headers);
        putCandy(box, key, data, contentType, userMetadata, owner, grants, precondition);
    }

    /**
     * Conditional put also storing the object's tag set ({@code x-amz-tagging}). A store that
     * cannot store tags rejects a put that carries some rather than silently dropping them.
     */
    default void putCandy(String box, String key, byte[] data, String contentType,
                          Map<String, String> userMetadata, ObjectHeaders headers, ObjectTags tags,
                          String owner, List<String> grants, CandyPrecondition precondition) {
        requireNoTags(tags);
        putCandy(box, key, data, contentType, userMetadata, headers, owner, grants, precondition);
    }

    /** Rejects object tags a store cannot keep (never silently drop them). */
    private static void requireNoTags(ObjectTags tags) {
        if (tags != null && !tags.isEmpty()) {
            throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                    "Object tags are not supported by this store");
        }
    }

    /** Rejects object headers a store cannot keep (never silently drop them). */
    private static void requireNoHeaders(ObjectHeaders headers) {
        if (headers != null && !headers.isEmpty()) {
            throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                    "Object headers are not supported by this store");
        }
    }

    /** Rejects a precondition a store cannot enforce atomically (never silently ignore one). */
    /**
     * Streamed put of a body that may be larger than one node frame (#248). {@code data} is read
     * to its end before anything is published, and a {@code RuntimeException} it throws (a failed
     * checksum, a body over the limit) aborts the put. The default buffers the body and calls
     * {@link #putCandy(String, String, byte[], String, Map, ObjectHeaders, String, List,
     * CandyPrecondition)}.
     */
    default void putCandyStream(String box, String key, java.io.InputStream data,
                                String contentType, Map<String, String> userMetadata,
                                ObjectHeaders headers, String owner, List<String> grants,
                                CandyPrecondition precondition) {
        putCandy(box, key, readAll(data), contentType, userMetadata, headers, owner, grants,
                precondition);
    }

    /**
     * Streamed put also storing the object's tag set. A store that cannot store tags rejects a put
     * that carries some rather than silently dropping them.
     */
    default void putCandyStream(String box, String key, java.io.InputStream data,
                                String contentType, Map<String, String> userMetadata,
                                ObjectHeaders headers, ObjectTags tags, String owner,
                                List<String> grants, CandyPrecondition precondition) {
        requireNoTags(tags);
        putCandyStream(box, key, data, contentType, userMetadata, headers, owner, grants,
                precondition);
    }

    /** Streamed {@link #uploadPart}, with the same contract as {@link #putCandyStream}. */
    default PartUploadInfo uploadPartStream(String box, String key, String uploadId,
                                            int partNumber, java.io.InputStream data) {
        return uploadPart(box, key, uploadId, partNumber, readAll(data));
    }

    private static byte[] readAll(java.io.InputStream data) {
        try {
            return data.readAllBytes();
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static void requireUnconditional(CandyPrecondition... preconditions) {
        for (CandyPrecondition p : preconditions) {
            if (p != null && !p.isNone()) {
                throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                        "Conditional requests are not supported by this store");
            }
        }
    }

    /**
     * Range GET: returns a byte window of an object. {@code firstByte}/{@code lastByte} follow the
     * HTTP {@code Range:} convention (inclusive on both ends, {@code -1} sentinel for "unbounded").
     */
    RangeBytes getCandyRange(String box, String key, long firstByte, long lastByte);

    CandyInfo headCandy(String box, String key);

    void deleteCandy(String box, String key);

    /** Conditional delete, evaluated by the key's owner atomically with the tombstone. */
    default void deleteCandy(String box, String key, CandyPrecondition precondition) {
        requireUnconditional(precondition);
        deleteCandy(box, key);
    }

    /** Same-Box server-side copy; returns the destination's metadata. */
    CandyInfo copyCandy(String box, String srcKey, String dstKey);

    default CandyInfo copyCandy(String box, String srcKey, String dstKey, String owner,
                                List<String> grants) {
        return copyCandy(box, srcKey, dstKey);
    }

    /**
     * Conditional copy: {@code precondition} on the destination, {@code sourcePrecondition} on the
     * source version that is copied, each evaluated by that key's owner.
     */
    default CandyInfo copyCandy(String box, String srcKey, String dstKey, String owner,
                                List<String> grants, CandyPrecondition precondition,
                                CandyPrecondition sourcePrecondition) {
        requireUnconditional(precondition, sourcePrecondition);
        return copyCandy(box, srcKey, dstKey, owner, grants);
    }

    /**
     * Conditional copy whose destination takes {@code contentType}/{@code userMetadata} instead of
     * the source's (S3 {@code x-amz-metadata-directive: REPLACE}); {@code dstKey} may equal
     * {@code srcKey}, which updates that object's metadata in place without rewriting its bytes.
     * A store that cannot replace metadata rejects it rather than silently keeping the source's.
     */
    default CandyInfo copyCandyReplacingMetadata(String box, String srcKey, String dstKey,
                                                 String owner, List<String> grants,
                                                 CandyPrecondition precondition,
                                                 CandyPrecondition sourcePrecondition,
                                                 String contentType,
                                                 Map<String, String> userMetadata) {
        throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                "Metadata replacement on copy is not supported by this store");
    }

    /**
     * {@link #copyCandyReplacingMetadata(String, String, String, String, List, CandyPrecondition,
     * CandyPrecondition, String, Map)} whose replacement also sets the standard object
     * {@code headers} (empty clears the source's). The default cannot clear headers, so a store
     * must override it to support any replacing copy.
     */
    default CandyInfo copyCandyReplacingMetadata(String box, String srcKey, String dstKey,
                                                 String owner, List<String> grants,
                                                 CandyPrecondition precondition,
                                                 CandyPrecondition sourcePrecondition,
                                                 String contentType,
                                                 Map<String, String> userMetadata,
                                                 ObjectHeaders headers) {
        throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                "Metadata replacement on copy is not supported by this store");
    }

    /**
     * Copy that replaces the source's tag set with {@code tags} (S3
     * {@code x-amz-tagging-directive: REPLACE}); its metadata is replaced as in
     * {@link #copyCandyReplacingMetadata} when {@code userMetadata} is non-null and kept otherwise.
     * The default cannot replace tags, so a store must override it.
     */
    default CandyInfo copyCandyReplacingTags(String box, String srcKey, String dstKey,
                                             String owner, List<String> grants,
                                             CandyPrecondition precondition,
                                             CandyPrecondition sourcePrecondition,
                                             String contentType, Map<String, String> userMetadata,
                                             ObjectHeaders headers, ObjectTags tags) {
        throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                "Tag replacement on copy is not supported by this store");
    }

    /**
     * Lists keys after {@code startAfter}; with a {@code delimiter} (nullable) keys roll up into
     * common prefixes that count toward {@code maxKeys}, and a {@code startAfter} equal to a common
     * prefix resumes past every key under it.
     */
    Listing listCandies(String box, String prefix, String startAfter, String delimiter, int maxKeys);

    // ---- ACLs ---------------------------------------------------------------------------------

    /** The Box's ACL document, empty when none exists (legacy Box / auth-unaware fake). */
    default Optional<BoxAcl> getBoxAcl(String box) {
        return Optional.empty();
    }

    default void setBoxAcl(String box, BoxAcl acl) {
        throw new UnsupportedOperationException("ACLs are not supported by this store");
    }

    default ObjectAcl getCandyAcl(String box, String key) {
        return ObjectAcl.NONE;
    }

    default void setCandyAcl(String box, String key, ObjectAcl acl) {
        throw new UnsupportedOperationException("ACLs are not supported by this store");
    }

    /**
     * Replaces an object's tag set (PutObjectTagging; empty is DeleteObjectTagging) without
     * changing its bytes, ETag or Last-Modified.
     */
    default void setCandyTags(String box, String key, ObjectTags tags) {
        throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                "Object tagging is not supported by this store");
    }

    // ---- multipart upload -------------------------------------------------------------------

    String createMultipartUpload(String box, String key, String contentType,
                                 Map<String, String> userMetadata);

    /** A multipart upload whose completed object is stored with the object {@code headers}. */
    default String createMultipartUpload(String box, String key, String contentType,
                                         Map<String, String> userMetadata, ObjectHeaders headers) {
        requireNoHeaders(headers);
        return createMultipartUpload(box, key, contentType, userMetadata);
    }

    /** A multipart upload whose completed object is stored with {@code headers} and {@code tags}. */
    default String createMultipartUpload(String box, String key, String contentType,
                                         Map<String, String> userMetadata, ObjectHeaders headers,
                                         ObjectTags tags) {
        requireNoTags(tags);
        return createMultipartUpload(box, key, contentType, userMetadata, headers);
    }

    PartUploadInfo uploadPart(String box, String key, String uploadId, int partNumber, byte[] data);

    PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                  String srcKey, long firstByte, long lastByte);

    /** Source-size predicate must be checked against the source version actually copied. */
    default PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                          String srcKey, long firstByte, long lastByte,
                                          long minSourceBytesExclusive) {
        if (minSourceBytesExclusive != 0) {
            throw new UnsupportedOperationException("Atomic source-size preconditions are not supported");
        }
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte);
    }

    /** Also requires {@code sourcePrecondition} to hold for the source version that is read. */
    default PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                          String srcKey, long firstByte, long lastByte,
                                          long minSourceBytesExclusive,
                                          CandyPrecondition sourcePrecondition) {
        requireUnconditional(sourcePrecondition);
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte,
                minSourceBytesExclusive);
    }

    CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                      List<PartUploadInfo> parts);

    default CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                              List<PartUploadInfo> parts, String owner,
                                              List<String> grants) {
        return completeMultipartUpload(box, key, uploadId, parts);
    }

    /** Conditional completion, evaluated by the target key's owner atomically with publishing. */
    default CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                              List<PartUploadInfo> parts, String owner,
                                              List<String> grants, CandyPrecondition precondition) {
        requireUnconditional(precondition);
        return completeMultipartUpload(box, key, uploadId, parts, owner, grants);
    }

    void abortMultipartUpload(String box, String key, String uploadId);

    MultipartListing listMultipartUploads(String box, String prefix, String keyMarker,
                                          String uploadIdMarker, int maxUploads);

    PartListing listParts(String box, String key, String uploadId, int partNumberMarker, int maxParts);
}
