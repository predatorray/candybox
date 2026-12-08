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
package me.predatorray.candybox.client;

import me.predatorray.candybox.common.namespace.NamespaceKeys;
import me.predatorray.candybox.common.namespace.NamespaceOperation;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.Validation;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.config.SizeLimits;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.Grant;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.exception.AccessDeniedException;
import me.predatorray.candybox.common.exception.AuthenticationException;
import me.predatorray.candybox.common.exception.BoxNotFoundException;
import me.predatorray.candybox.common.exception.BusyException;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.common.exception.CandyboxException;
import me.predatorray.candybox.common.exception.NotOwnerException;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.common.exception.StorageException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.coordination.CoordinationService;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.transport.Transport;

/**
 * The thin client library: exposes the public Candybox API over the {@link Transport} SPI. It builds
 * typed {@link Message}s, hands them to a {@link Router}, and maps responses back to results or the
 * Candybox exception hierarchy. Client-side size validation fails fast before a request is sent.
 *
 * <p>Every Box is hash-partitioned (its partition count is fixed at creation and cached here after a
 * {@code BoxInfo} lookup). Keyed operations route to the owner of the key's partition;
 * {@code deleteRange} and the listings fan out across every partition (listings merge pages in key
 * order); cross-partition {@code copy}/{@code rename}/{@code uploadPartCopy} fall back to a
 * client-side byte copy because the zero-copy path is only safe within one partition's manifest.
 *
 * <p>Construct with a {@code host:port} for a single node ({@link DirectRouter}), or with a
 * {@link CoordinationService} for a cluster ({@link ClusterRouter}, which resolves each partition's
 * owner and re-routes on {@code MOVED}). Large objects are buffered in memory for now; chunked
 * streaming over the wire is TODO(phase-2.5).
 */
public final class CandyboxClient implements BoxClient, AutoCloseable {

    /** The node's error type for a failed precondition (the exception's simple name). */
    private static final String PRECONDITION_FAILED =
            PreconditionFailedException.class.getSimpleName();

    private final Router router;
    private final SizeLimits limits;
    private final ConcurrentMap<String, Integer> partitionCounts = new ConcurrentHashMap<>();

    /** Single-node client talking directly to {@code host:port}. */
    public CandyboxClient(Transport transport, String host, int port) {
        this(transport, host, port, SizeLimits.defaults());
    }

    /** Single-node client with explicit size limits. */
    public CandyboxClient(Transport transport, String host, int port, SizeLimits limits) {
        this.router = new DirectRouter(transport, host, port);
        this.limits = limits;
    }

    /** Cluster-aware client: routes each request to the owning node via coordination. */
    public CandyboxClient(Transport transport, CoordinationService coordination, CandyboxConfig config) {
        this(new ClusterRouter(transport, coordination, config.routerCacheTtlMillis(),
                SystemClock.INSTANCE, config.routerUnownedRetryMillis(), Thread::sleep,
                config.clientConnectionsPerNode(), config.clientMaxConcurrentRequests(),
                config.clientAcquireTimeoutMillis(), config.clientRequestTimeoutMillis()),
                config.sizeLimits());
    }

    CandyboxClient(Router router, SizeLimits limits) {
        this.router = router;
        this.limits = limits;
    }

    // ---- Box admin -------------------------------------------------------------------------

    /** Creates a Box with the server's default partition count. */
    /** Creates a shared Box whose data is accessible only through namespace operations. */
    public void createNamespaceBox(String box, int partitionCount) {
        expectOk(router.callAny(new Message.CreateNamespaceBoxRequest(BoxName.of(box).value(), partitionCount)));
    }

    /** Backend/transport errors propagate; an interrupted PUT may have committed and renewed. */
    public Message.NamespaceResponse namespace(String box, String address,
            NamespaceOperation operation,
            String key, byte[] data, long ttl, long expectedVersion, int pageSize,
            String cursor, int partition) {
        var request = new Message.NamespaceRequest(BoxName.of(box).value(), address, operation,
                key, data == null ? new byte[0] : data, ttl, expectedVersion, pageSize, cursor, partition);
        Message response = operation == NamespaceOperation.ENUMERATE
                ? callPartition(box, partition, request)
                : callKey(box, NamespaceKeys.lifecycle(address), request);
        if (response instanceof Message.NamespaceResponse result) { return result; }
        throw mapResponse(response);
    }

    public Message.NamespaceResponse createNamespace(String box, String address, long idleTtlMillis) {
        return namespace(box, address, NamespaceOperation.CREATE,
                null, null, idleTtlMillis, 0, 128, null, 0);
    }

    public Message.NamespaceResponse putNamespaceItem(String box, String address, String key, byte[] data) {
        return namespace(box, address, NamespaceOperation.PUT,
                key, data, 0, 0, 128, null, 0);
    }

    public Message.NamespaceResponse getNamespaceItem(String box, String address, String key) {
        return namespace(box, address, NamespaceOperation.GET,
                key, null, 0, 0, 128, null, 0);
    }

    public Message.NamespaceResponse claimNamespaceExpiry(String box, String address, long version) {
        return namespace(box, address, NamespaceOperation.CLAIM_EXPIRY,
                null, null, 0, version, 128, null, 0);
    }

    public Message.NamespaceResponse cleanupNamespace(String box, String address, int pageSize) {
        return namespace(box, address, NamespaceOperation.CLEANUP,
                null, null, 0, 0, pageSize, null, 0);
    }

    public Message.NamespaceResponse headNamespace(String box, String address) {
        return namespace(box, address, NamespaceOperation.HEAD, null, null, 0, 0, 128, null, 0);
    }

    public Message.NamespaceResponse listNamespaceItems(String box, String address, int pageSize, String cursor) {
        return namespace(box, address, NamespaceOperation.LIST, null, null, 0, 0, pageSize, cursor, 0);
    }

    public Message.NamespaceResponse deleteNamespaceItem(String box, String address, String key) {
        return namespace(box, address, NamespaceOperation.DELETE, key, null, 0, 0, 128, null, 0);
    }

    public Message.NamespaceResponse clearNamespace(String box, String address, int pageSize, String cursor) {
        return namespace(box, address, NamespaceOperation.CLEAR, null, null, 0, 0, pageSize, cursor, 0);
    }

    public Message.NamespaceResponse enumerateNamespaces(String box, int partition, int pageSize, String cursor) {
        return namespace(box, null, NamespaceOperation.ENUMERATE, null, null, 0, 0, pageSize, cursor, partition);
    }

    public void createBox(String box) {
        createBox(box, 0);
    }

    /** Creates a Box with an explicit partition count ({@code 0} = the server's default). */
    public void createBox(String box, int partitionCount) {
        expectOk(router.callAny(new Message.CreateBoxRequest(BoxName.of(box).value(),
                partitionCount)));
    }

    public void deleteBox(String box, boolean force) {
        expectOk(router.callAny(new Message.DeleteBoxRequest(BoxName.of(box).value(), force)));
        partitionCounts.remove(box);
    }

    // ---- partition routing -------------------------------------------------------------------

    /** The Box's partition count, fetched once via {@code BoxInfo} and cached (it is immutable). */
    private int partitionCount(String box) {
        Integer cached = partitionCounts.get(box);
        if (cached != null) {
            return cached;
        }
        Message response = router.callAny(new Message.BoxInfoRequest(BoxName.of(box).value()));
        if (response instanceof Message.BoxInfoResponse info) {
            partitionCounts.put(box, info.partitionCount());
            return info.partitionCount();
        }
        if (response instanceof Message.NotFoundResponse) {
            throw new BoxNotFoundException(box);
        }
        throw mapResponse(response);
    }

    private int partitionFor(String box, String key) {
        return Partitioning.partitionOf(key, partitionCount(box));
    }

    /** Routes a keyed request to the owner of the key's partition. */
    private Message callKey(String box, String key, Message request) {
        return callPartition(box, partitionFor(box, key), request);
    }

    /**
     * Routes to a partition's owner. A partition with no owner may mean the Box was deleted by
     * another client, so the cached descriptor is revalidated before the retryable error surfaces.
     * That costs an extra {@code BoxInfo} round-trip per {@link NotOwnerException}, so keep this
     * off hot retry loops.
     */
    private Message callPartition(String box, int partition, Message request) {
        try {
            return router.callPartition(box, partition, request);
        } catch (NotOwnerException e) {
            revalidateBox(box, e);
            throw e;
        }
    }

    /**
     * Drops the cached partition count and re-asks the cluster: throws {@link BoxNotFoundException}
     * if the Box is gone, otherwise returns so the caller surfaces {@code original}. A failed lookup
     * is attached to {@code original} as suppressed.
     */
    private void revalidateBox(String box, RuntimeException original) {
        partitionCounts.remove(box);
        Message response;
        try {
            response = router.callAny(new Message.BoxInfoRequest(BoxName.of(box).value()));
        } catch (RuntimeException e) {
            original.addSuppressed(e);
            return;
        }
        if (response instanceof Message.NotFoundResponse) {
            throw new BoxNotFoundException(box);
        }
        if (response instanceof Message.BoxInfoResponse info) {
            partitionCounts.put(box, info.partitionCount());
        }
    }

    /** A fan-out page answered {@code NOT_FOUND}: the Box may be gone, else it maps as usual. */
    private CandyboxException fanOutFailure(String box, Message response) {
        CandyboxException failure = mapResponse(response);
        if (response instanceof Message.NotFoundResponse) {
            revalidateBox(box, failure);
        }
        return failure;
    }

    // ---- Candy ops -------------------------------------------------------------------------

    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, String idempotencyToken) {
        putCandy(box, key, data, contentType, userMetadata, idempotencyToken, null, List.of());
    }

    /**
     * {@code putCandy} stamping the object's owner / ACL grants (text form
     * {@code grantee:OP[+OP...]}). A non-null {@code owner} is only honored by the node when this
     * client authenticates as a super-principal (the S3 gateway); see {@code Message.PutCandyRequest}.
     */
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, String idempotencyToken, String owner,
                         List<String> grants) {
        putCandy(box, key, data, contentType, userMetadata, idempotencyToken, owner, grants,
                CandyPrecondition.NONE);
    }

    /**
     * Conditional put: the key's owner evaluates {@code precondition} against the live version
     * atomically with the write (S3 {@code If-None-Match: *} / {@code If-Match}).
     *
     * @throws PreconditionFailedException if the precondition does not hold (nothing is written)
     */
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, String idempotencyToken, String owner,
                         List<String> grants, CandyPrecondition precondition) {
        putCandy(box, key, data, contentType, userMetadata, ObjectHeaders.EMPTY, idempotencyToken,
                owner, grants, precondition);
    }

    /**
     * Conditional put also storing the standard object headers ({@code Cache-Control},
     * {@code Content-Disposition}, ...). A put with headers uses a request body version that nodes
     * predating stored headers reject, so it fails rather than silently dropping them.
     */
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, ObjectHeaders headers,
                         String idempotencyToken, String owner, List<String> grants,
                         CandyPrecondition precondition) {
        putCandy(box, key, data, contentType, userMetadata, headers, ObjectTags.EMPTY,
                idempotencyToken, owner, grants, precondition);
    }

    /**
     * Conditional put also storing the object's tag set ({@code x-amz-tagging}). A put with tags
     * uses a request body version that nodes predating object tags reject, so it fails rather than
     * silently dropping them.
     */
    public void putCandy(String box, String key, byte[] data, String contentType,
                         Map<String, String> userMetadata, ObjectHeaders headers, ObjectTags tags,
                         String idempotencyToken, String owner, List<String> grants,
                         CandyPrecondition precondition) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        Validation.checkUserMetadata(userMetadata, limits);
        ObjectHeaders.orEmpty(headers).validate();
        ObjectTags.orEmpty(tags).validate();
        Validation.checkCandySize(data.length, limits);
        expectOk(callKey(box, key, new Message.PutCandyRequest(BoxName.of(box).value(),
                candyKey.value(), contentType, userMetadata == null ? Map.of() : userMetadata,
                idempotencyToken, data, owner, grants == null ? List.of() : grants,
                precondition, headers, tags)));
    }

    /** Streaming put (buffers the stream in memory for now — TODO(phase-2): true streaming). */
    public void putCandy(String box, String key, InputStream data, String contentType,
                         Map<String, String> userMetadata, String idempotencyToken) {
        putCandy(box, key, readFully(data), contentType, userMetadata, idempotencyToken);
    }

    public byte[] getCandy(String box, String key) {
        Message response = callKey(box, key, new Message.GetCandyRequest(BoxName.of(box).value(),
                CandyKey.of(key).value()));
        if (response instanceof Message.CandyDataResponse data) {
            return data.data();
        }
        throw mapUnexpected(response, box, key);
    }

    /** Streaming get convenience: writes the bytes to {@code out}. */
    public void getCandy(String box, String key, OutputStream out) {
        byte[] data = getCandy(box, key);
        try {
            out.write(data);
        } catch (IOException e) {
            throw new StorageException("Failed writing Candy to output stream", e);
        }
    }

    /**
     * Range GET: returns a byte window of an object. Bounds follow HTTP {@code Range: bytes=…}
     * semantics (both ends inclusive):
     * <ul>
     *   <li>{@code firstByte >= 0, lastByte >= firstByte} → explicit window;</li>
     *   <li>{@code lastByte < 0} → "from {@code firstByte} to end";</li>
     *   <li>{@code firstByte < 0, lastByte > 0} → suffix range (last {@code lastByte} bytes).</li>
     * </ul>
     */
    public RangeBytes getCandyRange(String box, String key, long firstByte, long lastByte) {
        return getCandyRange(box, key, firstByte, lastByte, 0, CandyPrecondition.NONE);
    }

    private RangeBytes getCandyRange(String box, String key, long firstByte, long lastByte,
                                     long minSourceBytesExclusive,
                                     CandyPrecondition sourcePrecondition) {
        Message response = callKey(box, key, new Message.RangeGetCandyRequest(
                BoxName.of(box).value(), CandyKey.of(key).value(), firstByte, lastByte,
                minSourceBytesExclusive, sourcePrecondition));
        if (response instanceof Message.CandyDataResponse data) {
            // For range responses, contentLength is the slice length and totalLength is the whole
            // object; the resolved start byte is implicit: totalLength - sliceLength may differ from
            // firstByte for suffix ranges, so the caller should derive from the request bounds.
            return new RangeBytes(data.data(), data.totalLength(), data.contentLength(),
                    data.contentType(), data.userMetadata(), data.crc32c());
        }
        throw mapUnexpected(response, box, key);
    }

    public CandyInfo headCandy(String box, String key) {
        Message response = callKey(box, key, new Message.HeadCandyRequest(BoxName.of(box).value(),
                CandyKey.of(key).value()));
        if (response instanceof Message.HeadCandyResponse head) {
            return CandyInfo.of(head);
        }
        throw mapUnexpected(response, box, key);
    }

    /** Lists every Box in the cluster (from the contacted node's coordination view). */
    public List<String> listBoxes() {
        Message response = router.callAny(new Message.ListBoxesRequest());
        if (response instanceof Message.ListBoxesResponse boxes) {
            return boxes.boxes();
        }
        throw mapResponse(response);
    }

    /** Returns whether the Box exists. */
    public boolean headBox(String box) {
        Message response = router.callAny(new Message.HeadBoxRequest(BoxName.of(box).value()));
        if (response instanceof Message.OkResponse) {
            return true;
        }
        if (response instanceof Message.NotFoundResponse) {
            return false;
        }
        throw mapResponse(response);
    }

    /**
     * The Box's ACL document, or empty when the Box predates authorization (no document: any
     * authenticated principal has full access).
     *
     * @throws me.predatorray.candybox.common.exception.BoxNotFoundException if the Box is absent
     */
    public java.util.Optional<BoxAcl> getBoxAcl(String box) {
        Message response = router.callAny(new Message.GetBoxAclRequest(BoxName.of(box).value()));
        if (response instanceof Message.BoxAclResponse acl) {
            return java.util.Optional.of(new BoxAcl(Principal.parse(acl.owner()),
                    acl.grants().stream().map(Grant::parse).toList()));
        }
        if (response instanceof Message.NotFoundResponse) {
            if (!headBox(box)) {
                throw new BoxNotFoundException(box);
            }
            return java.util.Optional.empty();
        }
        throw mapResponse(response);
    }

    /** Replaces the Box's ACL document (owner + grants). Requires WRITE_ACP on the Box. */
    public void setBoxAcl(String box, BoxAcl acl) {
        expectOk(router.callAny(new Message.SetBoxAclRequest(BoxName.of(box).value(),
                acl.owner().toString(), acl.grants().stream().map(Grant::toText).toList())));
    }

    /** One object's owner + grants (owner null for objects written before authorization). */
    public ObjectAcl getCandyAcl(String box, String key) {
        Message response = callKey(box, key,
                new Message.GetCandyAclRequest(BoxName.of(box).value(), CandyKey.of(key).value()));
        if (response instanceof Message.CandyAclResponse acl) {
            return new ObjectAcl(acl.owner(), acl.grants().stream().map(Grant::parse).toList());
        }
        throw mapUnexpected(response, box, key);
    }

    /** Replaces one object's owner/grants (a metadata-only locator rewrite on the server). */
    public void setCandyAcl(String box, String key, ObjectAcl acl) {
        Message response = callKey(box, key,
                new Message.SetCandyAclRequest(BoxName.of(box).value(), CandyKey.of(key).value(),
                        acl.owner(), acl.grants().stream().map(Grant::toText).toList()));
        if (!(response instanceof Message.OkResponse)) {
            throw mapUnexpected(response, box, key);
        }
    }

    /**
     * Replaces one object's tag set (S3 PutObjectTagging; {@link ObjectTags#EMPTY} removes every
     * tag, DeleteObjectTagging) without changing its bytes, ETag or creation time. A node that
     * predates object tags does not know the request and drops the connection, so it fails.
     */
    public void setCandyTags(String box, String key, ObjectTags tags) {
        ObjectTags.orEmpty(tags).validate();
        Message response = callKey(box, key, new Message.SetCandyTagsRequest(
                BoxName.of(box).value(), CandyKey.of(key).value(), tags));
        if (!(response instanceof Message.OkResponse)) {
            throw mapUnexpected(response, box, key);
        }
    }

    public void deleteCandy(String box, String key) {
        deleteCandy(box, key, CandyPrecondition.NONE);
    }

    /**
     * Conditional delete (S3 {@code If-Match}), evaluated by the key's owner atomically with the
     * tombstone.
     *
     * @throws PreconditionFailedException if the precondition does not hold (nothing is deleted)
     */
    public void deleteCandy(String box, String key, CandyPrecondition precondition) {
        expectOk(callKey(box, key, new Message.DeleteCandyRequest(BoxName.of(box).value(),
                CandyKey.of(key).value(), precondition)));
    }

    // ---- multipart upload -------------------------------------------------------------------

    /** Initiates a multipart upload. Returns the {@code uploadId} the client uses for subsequent calls. */
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata) {
        return createMultipartUpload(box, key, contentType, userMetadata, ObjectHeaders.EMPTY);
    }

    /**
     * Initiates a multipart upload whose completed object is stored with the standard object
     * {@code headers}. With headers it uses a request body version that nodes predating stored
     * headers reject.
     */
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers) {
        return createMultipartUpload(box, key, contentType, userMetadata, headers,
                ObjectTags.EMPTY);
    }

    /**
     * Initiates a multipart upload whose completed object is stored with {@code headers} and the
     * tag set {@code tags}. With tags it uses a request body version that nodes predating object
     * tags reject.
     */
    public String createMultipartUpload(String box, String key, String contentType,
                                        Map<String, String> userMetadata, ObjectHeaders headers,
                                        ObjectTags tags) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        Validation.checkUserMetadata(userMetadata, limits);
        ObjectHeaders.orEmpty(headers).validate();
        ObjectTags.orEmpty(tags).validate();
        Message response = callKey(box, key, new Message.CreateMultipartUploadRequest(
                BoxName.of(box).value(), candyKey.value(), contentType,
                userMetadata == null ? Map.of() : userMetadata, headers, tags));
        if (response instanceof Message.CreateMultipartUploadResponse cr) {
            return cr.uploadId();
        }
        throw mapUnexpected(response, box, key);
    }

    /**
     * Uploads one part of a multipart upload. Returns the per-part CRC32C the server stored, which the
     * caller must supply back in {@link #completeMultipartUpload}.
     */
    public PartUploadInfo uploadPart(String box, String key, String uploadId, int partNumber,
                                     byte[] data) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        Validation.checkCandySize(data.length, limits);
        Message response = callKey(box, key, new Message.UploadPartRequest(BoxName.of(box).value(),
                candyKey.value(), uploadId, partNumber, data));
        if (response instanceof Message.UploadPartResponse up) {
            return new PartUploadInfo(partNumber, up.crc32c(), up.partLength(), up.md5Hex());
        }
        throw mapUnexpected(response, box, key);
    }

    // ---- streamed uploads (#248) ---------------------------------------------------------------

    /** Bytes sent per streamed-upload append frame (capped by what fits in one frame). */
    public static final int STREAM_CHUNK_BYTES = 4 << 20;
    /**
     * A streamed upload sends what it has after this long even if the frame is not full, so a slow
     * source still reaches the node well within its idle timeout.
     */
    static final long STREAM_FLUSH_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
    private static final String UNKNOWN_STREAM = "UnknownStream";

    /**
     * Streamed put: sends {@code data} to the key's owner in frames of at most
     * {@link #STREAM_CHUNK_BYTES} (a stream begin, appends, a commit), so the object may be larger
     * than one protocol frame and is never held in memory whole. The owner writes each append to
     * Syrups as it arrives and publishes the Candy, evaluating {@code precondition}, only at the
     * commit, which follows the end of {@code data}: a {@code RuntimeException} thrown while reading
     * {@code data} (for example a failed checksum) aborts the upload and publishes nothing.
     *
     * <p>Needs nodes that support streamed uploads (0.2+); an older node drops the connection at
     * the first stream frame, so the upload fails without writing anything. A stream lost to an
     * ownership change, a node restart or the idle timeout fails with {@link NotOwnerException}
     * (retriable by restarting the upload).
     */
    public void putCandyStream(String box, String key, InputStream data, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition) {
        putCandyStream(box, key, data, contentType, userMetadata, idempotencyToken, owner, grants,
                precondition, STREAM_CHUNK_BYTES);
    }

    /**
     * {@link #putCandyStream(String, String, InputStream, String, Map, String, String, List,
     * CandyPrecondition)} sending at most {@code chunkBytes} per frame, which must fit in the
     * nodes' (and this client's) frame size less {@link Message#INLINE_DATA_OVERHEAD_BYTES}.
     */
    public void putCandyStream(String box, String key, InputStream data, String contentType,
                               Map<String, String> userMetadata, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition,
                               int chunkBytes) {
        putCandyStream(box, key, data, contentType, userMetadata, ObjectHeaders.EMPTY,
                idempotencyToken, owner, grants, precondition, chunkBytes);
    }

    /** Streamed put also storing the standard object {@code headers} (see {@code putCandy}). */
    public void putCandyStream(String box, String key, InputStream data, String contentType,
                               Map<String, String> userMetadata, ObjectHeaders headers,
                               String idempotencyToken, String owner, List<String> grants,
                               CandyPrecondition precondition, int chunkBytes) {
        putCandyStream(box, key, data, contentType, userMetadata, headers, ObjectTags.EMPTY,
                idempotencyToken, owner, grants, precondition, chunkBytes);
    }

    /**
     * Streamed put also storing the object's tag set. With tags the stream's begin request uses a
     * body version that nodes predating object tags reject.
     */
    public void putCandyStream(String box, String key, InputStream data, String contentType,
                               Map<String, String> userMetadata, ObjectHeaders headers,
                               ObjectTags tags, String idempotencyToken, String owner,
                               List<String> grants, CandyPrecondition precondition,
                               int chunkBytes) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        Validation.checkUserMetadata(userMetadata, limits);
        ObjectHeaders.orEmpty(headers).validate();
        ObjectTags.orEmpty(tags).validate();
        Message response = stream(box, candyKey.value(), Message.StreamBeginRequest.put(
                BoxName.of(box).value(), candyKey.value(), contentType, userMetadata, headers,
                tags, idempotencyToken, owner, grants, precondition), data, chunkBytes);
        expectOk(response);
    }

    /**
     * Streamed {@link #uploadPart}: like {@link #putCandyStream}, for one part of a multipart
     * upload, so a part may be larger than one protocol frame.
     */
    public PartUploadInfo uploadPartStream(String box, String key, String uploadId, int partNumber,
                                           InputStream data) {
        return uploadPartStream(box, key, uploadId, partNumber, data, STREAM_CHUNK_BYTES);
    }

    /** {@link #uploadPartStream(String, String, String, int, InputStream)} with a frame budget. */
    public PartUploadInfo uploadPartStream(String box, String key, String uploadId, int partNumber,
                                           InputStream data, int chunkBytes) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        Message response = stream(box, candyKey.value(), Message.StreamBeginRequest.part(
                BoxName.of(box).value(), candyKey.value(), uploadId, partNumber), data, chunkBytes);
        if (response instanceof Message.UploadPartResponse up) {
            return new PartUploadInfo(partNumber, up.crc32c(), up.partLength(), up.md5Hex());
        }
        throw mapUnexpected(response, box, key);
    }

    /** Begins, appends and commits one stream; aborts it (best effort) on any failure. */
    private Message stream(String box, String key, Message.StreamBeginRequest begin,
                           InputStream data, int chunkBytes) {
        if (chunkBytes < 1) {
            throw new IllegalArgumentException("chunkBytes must be positive");
        }
        String boxName = begin.box();
        int partition = partitionFor(box, key);
        Message opened = callPartition(box, partition, begin);
        if (!(opened instanceof Message.StreamBeginResponse started)) {
            throw mapUnexpected(opened, box, key);
        }
        String streamId = started.streamId();
        boolean committed = false;
        try {
            long offset = 0;
            byte[] chunk;
            while ((chunk = readChunk(data, chunkBytes, STREAM_FLUSH_NANOS)) != null) {
                Message appended = callPartition(box, partition,
                        new Message.StreamAppendRequest(boxName, key, streamId, offset, chunk));
                if (!(appended instanceof Message.OkResponse)) {
                    throw mapStreamFailure(appended, box, key);
                }
                offset += chunk.length;
            }
            committed = true; // a failed commit has already ended the stream on the node
            Message done = callPartition(box, partition,
                    new Message.StreamCommitRequest(boxName, key, streamId, offset));
            if (done instanceof Message.ErrorResponse) {
                throw mapStreamFailure(done, box, key);
            }
            return done;
        } finally {
            if (!committed) {
                try {
                    callPartition(box, partition,
                            new Message.StreamAbortRequest(boxName, key, streamId));
                } catch (RuntimeException ignored) {
                    // The node also aborts streams that go idle.
                }
            }
        }
    }

    private CandyboxException mapStreamFailure(Message response, String box, String key) {
        if (response instanceof Message.ErrorResponse err && UNKNOWN_STREAM.equals(err.errorType())) {
            return new NotOwnerException(err.message());
        }
        return mapUnexpected(response, box, key);
    }

    /**
     * The next up to {@code max} bytes of {@code in}, or null at EOF; fewer once {@code flushNanos}
     * have passed with some bytes read (a slow source).
     */
    static byte[] readChunk(InputStream in, int max, long flushNanos) {
        byte[] buf = new byte[max];
        int off = 0;
        long deadline = System.nanoTime() + flushNanos;
        try {
            while (off < max && (off == 0 || System.nanoTime() - deadline < 0)) {
                int r = in.read(buf, off, max - off);
                if (r < 0) {
                    break;
                }
                off += r;
            }
        } catch (IOException e) {
            throw new StorageException("Failed reading the upload stream", e);
        }
        if (off == 0) {
            return null;
        }
        return off == max ? buf : java.util.Arrays.copyOf(buf, off);
    }

    /**
     * Materializes the multipart upload at its target key. {@code parts} enumerates every uploaded
     * part in ascending {@code partNumber} order, paired with the CRC32C returned by the matching
     * {@link #uploadPart}.
     */
    public CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                             List<PartUploadInfo> parts, String idempotencyToken) {
        return completeMultipartUpload(box, key, uploadId, parts, idempotencyToken, null,
                List.of());
    }

    /** {@code completeMultipartUpload} stamping the assembled object's owner/grants. */
    public CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                             List<PartUploadInfo> parts, String idempotencyToken,
                                             String owner, List<String> grants) {
        return completeMultipartUpload(box, key, uploadId, parts, idempotencyToken, owner, grants,
                CandyPrecondition.NONE);
    }

    /**
     * Conditional completion: the target's owner evaluates {@code precondition} against the
     * target key's live version atomically with publishing the object.
     *
     * @throws PreconditionFailedException if the precondition does not hold (the upload stays open)
     */
    public CandyInfo completeMultipartUpload(String box, String key, String uploadId,
                                             List<PartUploadInfo> parts, String idempotencyToken,
                                             String owner, List<String> grants,
                                             CandyPrecondition precondition) {
        CandyKey candyKey = CandyKey.of(key);
        Validation.checkCandyKey(candyKey, limits);
        List<Message.CompletedPart> wire = new ArrayList<>(parts.size());
        for (PartUploadInfo p : parts) {
            wire.add(new Message.CompletedPart(p.partNumber(), p.crc32c(), p.md5Hex(),
                    p.checksumCrc32c()));
        }
        Message response = callKey(box, key, new Message.CompleteMultipartUploadRequest(
                BoxName.of(box).value(), candyKey.value(), uploadId, wire, idempotencyToken, owner,
                grants == null ? List.of() : grants, precondition));
        if (response instanceof Message.HeadCandyResponse head) {
            return CandyInfo.of(head);
        }
        throw mapUnexpected(response, box, key);
    }

    /** Aborts a multipart upload; idempotent (a missing upload is a no-op, matching S3 behavior). */
    public void abortMultipartUpload(String box, String key, String uploadId) {
        expectOk(callKey(box, key, new Message.AbortMultipartUploadRequest(BoxName.of(box).value(),
                CandyKey.of(key).value(), uploadId)));
    }

    /**
     * Copies a byte range of {@code srcKey} into a part slot of an in-flight upload (same Box only).
     * Mirrors S3 {@code UploadPartCopy}. Bounds follow the HTTP Range convention; {@code -1} for
     * either bound means "open-ended" — pass {@code (-1, -1)} to copy the whole source.
     *
     * <p>When the source key lives in a different partition than the upload's target key, the copy
     * degrades to a client-side read + part upload (the zero-copy path needs both in one manifest).
     */
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte) {
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte, 0);
    }

    /**
     * Copies from a source larger than {@code minSourceBytesExclusive}, checked on the resolved
     * source version before range validation. Zero disables the predicate (native API behavior).
     */
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte,
                                         long minSourceBytesExclusive) {
        return uploadPartCopy(box, key, uploadId, partNumber, srcKey, firstByte, lastByte,
                minSourceBytesExclusive, CandyPrecondition.NONE);
    }

    /**
     * Also requires {@code sourcePrecondition} (S3 {@code x-amz-copy-source-if-*}) to hold for the
     * source version that is read, checked by the source's owner before it reads any byte.
     *
     * @throws PreconditionFailedException if the source precondition does not hold
     */
    public PartUploadInfo uploadPartCopy(String box, String key, String uploadId, int partNumber,
                                         String srcKey, long firstByte, long lastByte,
                                         long minSourceBytesExclusive,
                                         CandyPrecondition sourcePrecondition) {
        CandyPrecondition srcCondition = CandyPrecondition.orNone(sourcePrecondition);
        if (minSourceBytesExclusive < 0) {
            throw new ValidationException("Minimum source size must be nonnegative");
        }
        Validation.checkCandyKey(CandyKey.of(key), limits);
        Validation.checkCandyKey(CandyKey.of(srcKey), limits);
        int n = partitionCount(box);
        if (Partitioning.partitionOf(srcKey, n) != Partitioning.partitionOf(key, n)) {
            byte[] bytes = (firstByte < 0 && lastByte < 0 && minSourceBytesExclusive == 0
                    && srcCondition.isNone())
                    ? getCandy(box, srcKey)
                    : getCandyRange(box, srcKey, firstByte < 0 && lastByte < 0 ? 0 : firstByte,
                            lastByte, minSourceBytesExclusive, srcCondition).data();
            return uploadPart(box, key, uploadId, partNumber, bytes);
        }
        Message response = callKey(box, key, new Message.UploadPartCopyRequest(
                BoxName.of(box).value(), CandyKey.of(key).value(), uploadId, partNumber,
                CandyKey.of(srcKey).value(), firstByte, lastByte, minSourceBytesExclusive,
                srcCondition));
        if (response instanceof Message.UploadPartResponse up) {
            return new PartUploadInfo(partNumber, up.crc32c(), up.partLength(), up.md5Hex());
        }
        throw mapUnexpected(response, box, srcKey);
    }

    /** Lists in-flight multipart uploads in {@code box}, narrowed by an optional key prefix. */
    public MultipartListing listMultipartUploads(String box, String prefix, String keyMarker,
                                                 String uploadIdMarker, int maxUploads) {
        int n = partitionCount(box);
        int limit = maxUploads <= 0 ? 1000 : maxUploads;
        List<UploadEntry> all = new ArrayList<>();
        boolean anyTruncated = false;
        for (int p = 0; p < n; p++) {
            Message response = callPartition(box, p, new Message.ListMultipartUploadsRequest(
                    BoxName.of(box).value(), p, prefix, keyMarker, uploadIdMarker, limit));
            if (!(response instanceof Message.ListMultipartUploadsResponse page)) {
                throw fanOutFailure(box, response);
            }
            for (Message.InProgressUpload u : page.uploads()) {
                all.add(new UploadEntry(u.uploadId(), u.key(), u.createdAtMillis()));
            }
            if (page.nextKeyMarker() != null) {
                anyTruncated = true;
            }
        }
        all.sort(Comparator.comparing(UploadEntry::key, CandyKey::compareUtf8)
                .thenComparing(UploadEntry::uploadId));
        boolean truncated = anyTruncated || all.size() > limit;
        List<UploadEntry> rows = all.size() > limit ? new ArrayList<>(all.subList(0, limit)) : all;
        UploadEntry last = rows.isEmpty() ? null : rows.get(rows.size() - 1);
        return new MultipartListing(rows,
                truncated && last != null ? last.key() : null,
                truncated && last != null ? last.uploadId() : null);
    }

    /** Lists the parts recorded for one in-flight upload, paged by {@code partNumberMarker}. */
    public PartListing listParts(String box, String key, String uploadId, int partNumberMarker,
                                 int maxParts) {
        Message response = callKey(box, key, new Message.ListPartsRequest(BoxName.of(box).value(),
                CandyKey.of(key).value(), uploadId, partNumberMarker, maxParts));
        if (response instanceof Message.ListPartsResponse list) {
            List<PartUploadInfo> rows = new ArrayList<>();
            for (Message.UploadedPart p : list.parts()) {
                rows.add(new PartUploadInfo(p.partNumber(), p.crc32c(), p.partLength(), p.md5Hex()));
            }
            return new PartListing(rows, list.nextPartNumberMarker());
        }
        if (response instanceof Message.NotFoundResponse) {
            throw new CandyNotFoundException(box, key);
        }
        throw mapResponse(response);
    }

    /**
     * Server-side copy of {@code srcKey} to {@code dstKey} within the same Box. Zero-copy in both
     * cases: a same-partition copy reuses the stored bytes via one server-side call; a cross-partition
     * copy has the source owner stash its locator in coordination for the destination owner, which
     * points the new key at the very same Syrup segments (no bytes are moved). Returns the
     * destination's metadata.
     */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken) {
        return copyCandy(box, srcKey, dstKey, idempotencyToken, null, List.of());
    }

    /** {@code copyCandy} stamping the destination's owner/grants (S3: the requester owns a copy). */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken,
                               String owner, List<String> grants) {
        return copyCandy(box, srcKey, dstKey, idempotencyToken, owner, grants,
                CandyPrecondition.NONE, CandyPrecondition.NONE);
    }

    /**
     * Conditional copy. {@code sourcePrecondition} (S3 {@code x-amz-copy-source-if-*}) is checked
     * by the source's owner against the version that is copied; {@code precondition} (S3
     * {@code If-Match} / {@code If-None-Match}) by the destination's owner against the
     * destination's live version, atomically with the write. Across partitions, the source
     * check happens when the source owner relays its locator and the destination check when the
     * destination owner commits; each is atomic on its own key.
     *
     * @throws PreconditionFailedException if either precondition does not hold (nothing is written)
     */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition,
                               CandyPrecondition sourcePrecondition) {
        return copyCandy(box, srcKey, dstKey, idempotencyToken, owner, grants, precondition,
                sourcePrecondition, null, null);
    }

    /**
     * Conditional copy whose destination takes {@code contentType}/{@code userMetadata} instead of
     * the source's when {@code userMetadata} is non-null (S3 metadata directive {@code REPLACE}).
     * Such a copy may also target {@code srcKey} itself, updating its metadata in place without
     * rewriting the bytes. A null {@code userMetadata} keeps the source's metadata. A replacing
     * copy uses a request body version that nodes predating replacement reject, so it fails
     * rather than silently keeping the source's metadata.
     */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition,
                               CandyPrecondition sourcePrecondition, String contentType,
                               Map<String, String> userMetadata) {
        return copyCandy(box, srcKey, dstKey, idempotencyToken, owner, grants, precondition,
                sourcePrecondition, contentType, userMetadata, ObjectHeaders.EMPTY);
    }

    /**
     * Copy as above whose replacement (non-null {@code userMetadata}) also replaces the source's
     * standard object headers with {@code headers} (none when null or empty); a plain copy keeps
     * the source's headers and ignores {@code headers}. Every replacing copy uses a request body
     * version that nodes predating stored headers reject, since such a node would keep the
     * source's headers.
     */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition,
                               CandyPrecondition sourcePrecondition, String contentType,
                               Map<String, String> userMetadata, ObjectHeaders headers) {
        return copyCandy(box, srcKey, dstKey, idempotencyToken, owner, grants, precondition,
                sourcePrecondition, contentType, userMetadata, headers, null);
    }

    /**
     * Copy as above that also replaces the source's tag set with {@code tags} when non-null (S3
     * {@code x-amz-tagging-directive: REPLACE}, independent of the metadata replacement); a null
     * {@code tags} keeps the source's tags. A tag-replacing copy uses a request body version that
     * nodes predating object tags reject, since such a node would keep the source's tags.
     */
    public CandyInfo copyCandy(String box, String srcKey, String dstKey, String idempotencyToken,
                               String owner, List<String> grants, CandyPrecondition precondition,
                               CandyPrecondition sourcePrecondition, String contentType,
                               Map<String, String> userMetadata, ObjectHeaders headers,
                               ObjectTags tags) {
        List<String> g = grants == null ? List.of() : grants;
        if (userMetadata != null) {
            Validation.checkUserMetadata(userMetadata, limits);
            ObjectHeaders.orEmpty(headers).validate();
        }
        if (tags != null) {
            tags.validate();
        }
        Message.MetadataReplacement replacement = userMetadata == null ? null
                : new Message.MetadataReplacement(contentType, userMetadata, headers);
        if (partitionFor(box, srcKey) == partitionFor(box, dstKey)) {
            return copyOrRename(box, srcKey, new Message.CopyCandyRequest(BoxName.of(box).value(),
                    CandyKey.of(srcKey).value(), CandyKey.of(dstKey).value(), idempotencyToken,
                    owner, g, precondition, sourcePrecondition, replacement, tags));
        }
        // Cross-partition zero-copy: the source owner stashes its locator, the destination owner
        // points the new key at the same segments.
        Message.CandyLocatorResponse loc = resolveLocator(box, srcKey,
                new Message.GetCandyLocatorRequest(BoxName.of(box).value(),
                        CandyKey.of(srcKey).value(), sourcePrecondition));
        return zeroCopyPut(box, dstKey, new Message.ZeroCopyPutRequest(BoxName.of(box).value(),
                CandyKey.of(dstKey).value(), partitionFor(box, srcKey), loc.relayToken(), owner, g,
                idempotencyToken, precondition, replacement, tags));
    }

    /**
     * Rename/move of {@code srcKey} to {@code dstKey} within the same Box. A same-partition rename is
     * zero-copy and atomic. A cross-partition rename is zero-copy and <em>eventually</em> atomic: it
     * prepares a durable intent on the source owner, writes the destination via a zero-copy put, then
     * finalizes the source delete (LWW-conditioned on the source's HLC). If the final step is lost,
     * the source owner's maintenance sweep finalizes it via the coordination rendezvous marker — so a
     * crash converges to "destination present, source gone" rather than leaving both keys live
     * forever. Returns the destination's metadata.
     */
    public CandyInfo renameCandy(String box, String srcKey, String dstKey, String idempotencyToken) {
        if (partitionFor(box, srcKey) == partitionFor(box, dstKey)) {
            return copyOrRename(box, srcKey, new Message.RenameCandyRequest(BoxName.of(box).value(),
                    CandyKey.of(srcKey).value(), CandyKey.of(dstKey).value(), idempotencyToken));
        }
        int srcPartition = partitionFor(box, srcKey);
        int dstPartition = partitionFor(box, dstKey);
        String token = idempotencyToken != null ? idempotencyToken
                : java.util.UUID.randomUUID().toString();

        // 1. Prepare on the source owner: resolve the locator and durably record the rename intent.
        Message.CandyLocatorResponse loc = resolveLocator(box, srcKey,
                new Message.PrepareRenameRequest(BoxName.of(box).value(), CandyKey.of(srcKey).value(),
                        CandyKey.of(dstKey).value(), dstPartition, token));
        // 2. Zero-copy put on the destination owner (preserves the source's owner/grants).
        CandyInfo result = zeroCopyPut(box, dstKey, new Message.ZeroCopyPutRequest(
                BoxName.of(box).value(), CandyKey.of(dstKey).value(), srcPartition,
                loc.relayToken(), null, List.of(), token));
        // 3. Finalize the source delete (best-effort fast path; the maintenance sweep is the backstop).
        callPartition(box, srcPartition, new Message.CompleteRenameRequest(
                BoxName.of(box).value(), CandyKey.of(srcKey).value(), srcPartition, token, loc.hlc()));
        return result;
    }

    private CandyInfo copyOrRename(String box, String srcKey, Message request) {
        Message response = callKey(box, srcKey, request);
        if (response instanceof Message.HeadCandyResponse head) {
            return CandyInfo.of(head);
        }
        throw mapUnexpected(response, box, srcKey);
    }

    /** Sends a locator-resolving request to the source's partition owner and unwraps the response. */
    private Message.CandyLocatorResponse resolveLocator(String box, String srcKey, Message request) {
        Message response = callPartition(box, partitionFor(box, srcKey), request);
        if (response instanceof Message.CandyLocatorResponse loc) {
            return loc;
        }
        throw mapUnexpected(response, box, srcKey);
    }

    /** Sends a zero-copy put to the destination's partition owner and unwraps the head response. */
    private CandyInfo zeroCopyPut(String box, String dstKey, Message.ZeroCopyPutRequest request) {
        Message response = callPartition(box, partitionFor(box, dstKey), request);
        if (response instanceof Message.HeadCandyResponse head) {
            return CandyInfo.of(head);
        }
        throw mapUnexpected(response, box, dstKey);
    }

    /**
     * Deletes every Candy whose key starts with {@code prefix} using one server-side range tombstone
     * per partition (fanned out; not atomic across partitions, but idempotent to retry). An
     * empty/null prefix deletes the whole Box's contents.
     */
    public void deleteRangeByPrefix(String box, String prefix) {
        int n = partitionCount(box);
        for (int p = 0; p < n; p++) {
            Message response = callPartition(box, p, new Message.DeleteRangeRequest(
                    BoxName.of(box).value(), p, prefix == null ? "" : prefix, null, null));
            if (!(response instanceof Message.OkResponse)) {
                throw fanOutFailure(box, response);
            }
        }
    }

    /**
     * Deletes every Candy whose key falls in {@code [startKey, endKey)} (either bound nullable) using
     * one server-side range tombstone per partition (fanned out; idempotent to retry).
     */
    public void deleteRange(String box, String startKey, String endKey) {
        int n = partitionCount(box);
        for (int p = 0; p < n; p++) {
            Message response = callPartition(box, p, new Message.DeleteRangeRequest(
                    BoxName.of(box).value(), p, null, startKey, endKey));
            if (!(response instanceof Message.OkResponse)) {
                throw fanOutFailure(box, response);
            }
        }
    }

    public Listing listCandies(String box, String prefix, String startAfter, int maxKeys) {
        return listCandies(box, prefix, null, null, startAfter, false, maxKeys);
    }

    /**
     * Range/directional listing: lists live Candies over the half-open window {@code [startKey, endKey)}
     * (either bound nullable), optionally narrowed by {@code prefix}, walked forward or in reverse, and
     * paged via {@code startAfter} (the previous page's {@code nextStartAfter}, exclusive in the scan
     * direction). Internally scatter-gathers every partition and merges pages in key order.
     */
    public Listing listCandies(String box, String prefix, String startKey, String endKey,
                               String startAfter, boolean reverse, int maxKeys) {
        return listCandies(box, prefix, startKey, endKey, startAfter, reverse, null, maxKeys);
    }

    /**
     * {@link #listCandies(String, String, String, String, String, boolean, int)} with an optional
     * {@code delimiter}: keys containing it after {@code prefix} roll up into common prefixes, each
     * listed once even when it spans several partitions, and {@code maxKeys} bounds keys plus
     * prefixes. {@code nextStartAfter} may then be a common prefix; passing it back resumes past it.
     */
    public Listing listCandies(String box, String prefix, String startKey, String endKey,
                               String startAfter, boolean reverse, String delimiter, int maxKeys) {
        int n = partitionCount(box);
        // One row per key or distinct common prefix; a common prefix maps to a null entry.
        Comparator<CandyKey> order = reverse ? Comparator.reverseOrder() : Comparator.naturalOrder();
        TreeMap<CandyKey, Listing.Entry> rows = new TreeMap<>(order);
        boolean anyTruncated = false;
        for (int p = 0; p < n; p++) {
            Message response = callPartition(box, p, new Message.ListCandiesRequest(
                    BoxName.of(box).value(), p, prefix, startAfter, maxKeys, startKey, endKey,
                    reverse, delimiter));
            if (!(response instanceof Message.ListCandiesResponse page)) {
                throw fanOutFailure(box, response);
            }
            for (Message.ListedCandy c : page.entries()) {
                rows.put(CandyKey.of(c.key()),
                        new Listing.Entry(c.key(), c.contentLength(), c.createdAtMillis(),
                                c.crc32c(), c.partCount(), c.etag()));
            }
            for (String commonPrefix : page.commonPrefixes()) {
                rows.putIfAbsent(CandyKey.of(commonPrefix), null);
            }
            if (page.nextStartAfter() != null) {
                anyTruncated = true;
            }
        }
        // Each partition page holds its first maxKeys rows past the cursor, so the merged first
        // maxKeys are globally correct: anything a truncated partition withheld sorts after its
        // page's last (returned) row and therefore after the merged page too.
        List<Listing.Entry> entries = new ArrayList<>();
        List<String> commonPrefixes = new ArrayList<>();
        String last = null;
        boolean overflow = false;
        for (Map.Entry<CandyKey, Listing.Entry> row : rows.entrySet()) {
            if (maxKeys > 0 && entries.size() + commonPrefixes.size() == maxKeys) {
                overflow = true;
                break;
            }
            if (row.getValue() == null) {
                commonPrefixes.add(row.getKey().value());
            } else {
                entries.add(row.getValue());
            }
            last = row.getKey().value();
        }
        String next = (anyTruncated || overflow) ? last : null;
        return new Listing(entries, next, commonPrefixes);
    }

    @Override
    public void close() {
        router.close();
    }

    // ---- internals -------------------------------------------------------------------------

    private void expectOk(Message response) {
        if (!(response instanceof Message.OkResponse)) {
            throw mapResponse(response);
        }
    }

    private CandyboxException mapResponse(Message response) {
        if (response instanceof Message.BusyResponse busy) {
            return new BusyException("Server busy; retry after " + busy.retryAfterMillis() + "ms");
        }
        if (response instanceof Message.AuthFailedResponse failed) {
            return new AuthenticationException(failed.message());
        }
        if (response instanceof Message.AccessDeniedResponse denied) {
            return new AccessDeniedException(denied.message());
        }
        if (response instanceof Message.ErrorResponse err) {
            if (PRECONDITION_FAILED.equals(err.errorType())) {
                return PreconditionFailedException.fromWire(err.message());
            }
            return new CandyboxException(err.errorType() + ": " + err.message());
        }
        if (response instanceof Message.NotFoundResponse) {
            return new CandyboxException("Not found");
        }
        if (response instanceof Message.MovedResponse moved) {
            // Only reachable via the DirectRouter (the ClusterRouter re-routes MOVED internally).
            return new NotOwnerException("owned by node " + moved.ownerNodeId());
        }
        if (response instanceof Message.UnavailableResponse) {
            // Likewise: the ClusterRouter retries a handover gap itself.
            return new NotOwnerException("partition has no current owner");
        }
        return new CandyboxException("Unexpected response: " + response.opcode());
    }

    private CandyboxException mapUnexpected(Message response, String box, String key) {
        if (response instanceof Message.NotFoundResponse) {
            return new CandyNotFoundException(box, key);
        }
        return mapResponse(response);
    }

    private static byte[] readFully(InputStream in) {
        try {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new StorageException("Failed reading input stream", e);
        }
    }

    /**
     * Metadata returned by {@code headCandy} (and by copy, rename and multipart completion).
     * {@code crc32c} is the content tag: the whole-object CRC32C of a single-part Candy, or the
     * CRC32C of the part CRCs of a multipart one. {@code partCount} is the stored part count
     * ({@code > 1} only for a multipart Candy or a zero-copy copy/rename of one). {@code etag} is
     * the stored S3 ETag, or {@code null} for a Candy written before ETags were stored (or served
     * by a node that predates them). {@code headers} are the stored standard object headers (none
     * from a node that predates them), and {@code tags} its tag set (none from such a node).
     */
    public record CandyInfo(long contentLength, String contentType, Map<String, String> userMetadata,
                            int crc32c, long createdAtMillis, int partCount, ObjectEtag etag,
                            ObjectHeaders headers, ObjectTags tags) {
        public CandyInfo {
            headers = ObjectHeaders.orEmpty(headers);
            tags = ObjectTags.orEmpty(tags);
        }

        /** Metadata without object tags. */
        public CandyInfo(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, long createdAtMillis, int partCount, ObjectEtag etag,
                         ObjectHeaders headers) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, etag,
                    headers, ObjectTags.EMPTY);
        }

        /** Metadata without stored object headers. */
        public CandyInfo(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, long createdAtMillis, int partCount, ObjectEtag etag) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, etag,
                    ObjectHeaders.EMPTY);
        }

        static CandyInfo of(Message.HeadCandyResponse head) {
            return new CandyInfo(head.contentLength(), head.contentType(), head.userMetadata(),
                    head.crc32c(), head.createdAtMillis(), head.partCount(), head.etag(),
                    head.headers(), head.tags());
        }

        /** Single-part metadata (part count {@code 1}). */
        public CandyInfo(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, long createdAtMillis) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, 1);
        }

        /** Metadata without a stored ETag. */
        public CandyInfo(long contentLength, String contentType, Map<String, String> userMetadata,
                         int crc32c, long createdAtMillis, int partCount) {
            this(contentLength, contentType, userMetadata, crc32c, createdAtMillis, partCount, null);
        }
    }

    /**
     * Per-part receipt returned by {@link #uploadPart}: the partNumber, server-side CRC, length and
     * MD5 ({@code md5Hex}, {@code null} from a node that predates stored ETags). Passed back to
     * {@link #completeMultipartUpload}, which matches the MD5 when present, else the CRC32C.
     * {@code checksumCrc32c} is only used on completion: a separately stated part CRC32C
     * (nullable) that the node checks against the recorded part.
     */
    public record PartUploadInfo(int partNumber, int crc32c, long partLength, String md5Hex,
                                 Integer checksumCrc32c) {
        /** A receipt without an MD5. */
        public PartUploadInfo(int partNumber, int crc32c, long partLength) {
            this(partNumber, crc32c, partLength, null);
        }

        /** A receipt without a stated checksum. */
        public PartUploadInfo(int partNumber, int crc32c, long partLength, String md5Hex) {
            this(partNumber, crc32c, partLength, md5Hex, null);
        }

        /** This part, naming {@code checksum} as its stated CRC32C for completion. */
        public PartUploadInfo withChecksumCrc32c(Integer checksum) {
            return new PartUploadInfo(partNumber, crc32c, partLength, md5Hex, checksum);
        }
    }

    /** A page of {@link #listMultipartUploads} results. */
    public record MultipartListing(List<UploadEntry> uploads, String nextKeyMarker,
                                   String nextUploadIdMarker) {
        public boolean isTruncated() {
            return nextKeyMarker != null;
        }
    }

    /** One row of an in-progress upload listing. */
    public record UploadEntry(String uploadId, String key, long createdAtMillis) {
    }

    /** A page of {@link #listParts} results. */
    public record PartListing(List<PartUploadInfo> parts, int nextPartNumberMarker) {
        public boolean isTruncated() {
            return nextPartNumberMarker > 0;
        }
    }

    /**
     * Result of a {@link #getCandyRange} call: the slice bytes plus the whole-object's total length,
     * so the caller (e.g. the S3 gateway) can synthesize a {@code Content-Range} header.
     *
     * @param data           the slice bytes
     * @param totalLength    total length of the whole object
     * @param sliceLength    length of {@code data} (== {@code data.length})
     * @param contentType    object content-type (whole-object, not slice-specific)
     * @param userMetadata   object user-metadata (whole-object)
     * @param crc32c         first-part CRC32C (informational; not a per-slice checksum)
     */
    public record RangeBytes(byte[] data, long totalLength, long sliceLength, String contentType,
                             Map<String, String> userMetadata, int crc32c) {
    }

    /**
     * A page of {@code listCandies} results. {@code nextStartAfter} is the page's last row (a key or
     * a common prefix), or {@code null} when the listing is exhausted.
     */
    public record Listing(List<Entry> entries, String nextStartAfter, List<String> commonPrefixes) {
        public Listing {
            commonPrefixes = commonPrefixes == null ? List.of() : List.copyOf(commonPrefixes);
        }

        public Listing(List<Entry> entries, String nextStartAfter) {
            this(entries, nextStartAfter, List.of());
        }

        public boolean isTruncated() {
            return nextStartAfter != null;
        }

        /**
         * One listed Candy. {@code crc32c}/{@code partCount}/{@code etag} are its content tag, part
         * count and stored ETag, as in {@link CandyInfo}; {@code partCount == 0} means the node
         * predates them (no tag known).
         */
        public record Entry(String key, long contentLength, long createdAtMillis, int crc32c,
                            int partCount, ObjectEtag etag) {
            /** An entry without a content tag ({@code partCount == 0}). */
            public Entry(String key, long contentLength, long createdAtMillis) {
                this(key, contentLength, createdAtMillis, 0, 0);
            }

            /** An entry without a stored ETag. */
            public Entry(String key, long contentLength, long createdAtMillis, int crc32c,
                         int partCount) {
                this(key, contentLength, createdAtMillis, crc32c, partCount, null);
            }
        }
    }
}
