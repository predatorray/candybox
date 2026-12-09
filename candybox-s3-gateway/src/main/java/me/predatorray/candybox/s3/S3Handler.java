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

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.ReferenceCountUtil;
import java.util.ArrayDeque;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import me.predatorray.candybox.client.CandyboxClient.CandyInfo;
import me.predatorray.candybox.client.CandyboxClient.Listing;
import me.predatorray.candybox.client.CandyboxClient.MultipartListing;
import me.predatorray.candybox.client.CandyboxClient.PartListing;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.client.CandyboxClient.RangeBytes;
import me.predatorray.candybox.client.CandyboxClient.UploadEntry;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.Grant;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.exception.PreconditionFailedException;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.s3.S3Router.S3Action;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Netty inbound handler: turns an aggregated {@link FullHttpRequest} into Candybox client calls and
 * writes back an S3-shaped response. Added to the pipeline behind a blocking {@code EventExecutorGroup}
 * (see {@link S3GatewayServer}) so the synchronous {@link CandyStore} calls never block an I/O event
 * loop.
 *
 * <p>Request bodies are aggregated (bounded by one node frame, see {@link S3BodyLimitHandler}); GET
 * bodies larger than a frame are streamed as a sequence of range reads. Path-style addressing only,
 * anonymous (the {@code Authorization} header is accepted and ignored). See {@code S3_GATEWAY_PLAN.md}.
 */
final class S3Handler extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = LoggerFactory.getLogger(S3Handler.class);
    private static final String META_PREFIX = "x-amz-meta-";
    private static final int DEFAULT_MAX_KEYS = 1000;
    private static final int MAX_STREAM_CHUNK_BYTES = 8 << 20;
    private static final int MAX_GET_ATTEMPTS = 3;
    private static final long MIN_RANGE_COPY_SOURCE_BYTES = 5L * 1024 * 1024;

    private final CandyStore store;
    private final S3GatewayConfig config;
    private final S3Authenticator authenticator;
    private final S3AccessControl access;
    /** The STS endpoint on {@code POST /}, or {@code null} when temporary credentials are off. */
    private final S3Sts sts;
    /**
     * Where streamed uploads run (#276), off this handler's worker thread; {@code null} runs them
     * inline (unit tests on an {@code EmbeddedChannel}).
     */
    private final S3StreamedUploads streamedUploads;

    // Per-connection state, touched only from this handler's executor. HTTP/1.1 responses must go
    // out in request order, so requests that arrive while a GET body or a streamed upload is in
    // flight wait here. A streamed upload runs on a thread of streamedUploads: it only reads
    // uploadBody and writes its response, and hands every change of this state back to the
    // executor (see markClosing and uploadEnded).
    private final ArrayDeque<Object> queued = new ArrayDeque<>();
    private boolean streaming;
    private boolean closing;
    /** The body of the streamed upload being handled (see {@link S3UploadStreamer}), else null. */
    private volatile S3StreamingBody uploadBody;

    /** Auth-disabled handler (anonymous full access) — the pre-SigV4 behavior, used by tests. */
    S3Handler(CandyStore store, S3GatewayConfig config) {
        this(store, config,
                new S3Authenticator(false, true, key -> java.util.Optional.empty(),
                        config.region(), me.predatorray.candybox.common.SystemClock.INSTANCE),
                new S3AccessControl(false, store));
    }

    S3Handler(CandyStore store, S3GatewayConfig config, S3Authenticator authenticator,
              S3AccessControl access) {
        this(store, config, authenticator, access, null);
    }

    S3Handler(CandyStore store, S3GatewayConfig config, S3Authenticator authenticator,
              S3AccessControl access, S3Sts sts) {
        this(store, config, authenticator, access, sts, null);
    }

    S3Handler(CandyStore store, S3GatewayConfig config, S3Authenticator authenticator,
              S3AccessControl access, S3Sts sts, S3StreamedUploads streamedUploads) {
        this.sts = sts;
        this.streamedUploads = streamedUploads;
        this.store = store;
        this.config = config;
        this.authenticator = authenticator;
        this.access = access;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!(msg instanceof FullHttpRequest) && !(msg instanceof S3BodyLimitHandler.Rejected)
                && !(msg instanceof S3UploadStreamer.Streamed)) {
            ctx.fireChannelRead(msg);
        } else if (closing) {
            release(msg);
        } else if (streaming) {
            queued.add(msg);
        } else {
            serve(ctx, msg);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        abandon();
        ctx.fireChannelInactive();
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        abandon();
    }

    private void serve(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof S3BodyLimitHandler.Rejected rejected) {
            // Close once the error is out and the client has finished sending the refused body.
            closing = true;
            abandon();
            ctx.writeAndFlush(rejected.response()).addListener(
                    f -> rejected.bodyDone().whenComplete((v, t) -> ctx.channel().close()));
            return;
        }
        if (msg instanceof S3UploadStreamer.Streamed streamed) {
            serveStreamed(ctx, streamed);
            return;
        }
        FullHttpRequest request = (FullHttpRequest) msg;
        try {
            handle(ctx, request);
        } finally {
            request.release();
        }
    }

    /**
     * A streamed upload (#276): runs on a thread of {@link #streamedUploads}, so a client that
     * sends its body slowly holds that thread only, never this connection's worker thread (shared
     * with other connections). Requests that arrive meanwhile queue behind it, as behind a
     * streamed GET. Past {@code s3.streamed-uploads.max} running uploads it is refused with
     * {@code 503 SlowDown} before its body is read.
     */
    private void serveStreamed(ChannelHandlerContext ctx, S3UploadStreamer.Streamed streamed) {
        if (streamedUploads == null) {
            runStreamed(ctx, streamed);
            if (!closing) {
                ctx.channel().config().setAutoRead(true);
            }
            return;
        }
        streaming = true;
        boolean started = streamedUploads.tryStart(() -> {
            try {
                runStreamed(ctx, streamed);
            } finally {
                try {
                    ctx.executor().execute(() -> uploadEnded(ctx));
                } catch (java.util.concurrent.RejectedExecutionException shutDown) {
                    // The gateway is stopping; the connection closes with it.
                }
            }
        }, () -> {
            // The gateway shut down before this upload got a thread.
            release(streamed);
            ctx.channel().close();
        });
        if (!started) {
            streaming = false;
            refuseStreamed(ctx, streamed);
        }
    }

    private void runStreamed(ChannelHandlerContext ctx, S3UploadStreamer.Streamed streamed) {
        uploadBody = streamed.body();
        try {
            handle(ctx, streamed.request());
        } catch (RuntimeException e) {
            LOG.warn("Streamed upload failed unanswered", e);
            ctx.channel().close();
        } finally {
            uploadBody = null;
            streamed.request().release();
        }
    }

    /** Answers a streamed upload over the cap with 503 SlowDown; its body is not read. */
    private void refuseStreamed(ChannelHandlerContext ctx, S3UploadStreamer.Streamed streamed) {
        FullHttpRequest request = streamed.request();
        uploadBody = streamed.body();
        try {
            sendError(ctx, request, S3ErrorCode.SLOW_DOWN, "Too many concurrent streamed uploads"
                            + " on this gateway (s3.streamed-uploads.max); retry later",
                    requestTarget(request.uri()).rawPath(), UUID.randomUUID().toString());
        } finally {
            uploadBody = null;
            request.release();
        }
    }

    /** Executor: the streamed upload's thread is done; serve what queued behind it. */
    private void uploadEnded(ChannelHandlerContext ctx) {
        if (closing) {
            streaming = false;
            abandon();
        } else {
            streamEnded(ctx);
        }
    }

    /**
     * The connection closes after the response being sent: drop what queued behind it. From a
     * streamed upload's thread the change is handed to the executor, which runs it before
     * {@link #uploadEnded} (scheduled later by the same thread).
     */
    private void markClosing(ChannelHandlerContext ctx) {
        if (ctx.executor().inEventLoop()) {
            closing = true;
            abandon();
        } else {
            ctx.executor().execute(() -> {
                closing = true;
                abandon();
            });
        }
    }

    /** Ends a streamed body: serves the requests that queued behind it, in order. */
    private void streamEnded(ChannelHandlerContext ctx) {
        streaming = false;
        ctx.channel().config().setAutoRead(true);
        Object next;
        while (!streaming && !closing && (next = queued.poll()) != null) {
            serve(ctx, next);
        }
    }

    /** The stream was cut off and the connection is closing: nothing queued will be answered. */
    private void streamAborted(ChannelHandlerContext ctx) {
        streaming = false;
        closing = true;
        abandon();
        ctx.close();
    }

    private void abandon() {
        Object next;
        while ((next = queued.poll()) != null) {
            release(next);
        }
    }

    private static void release(Object msg) {
        if (msg instanceof S3BodyLimitHandler.Rejected rejected) {
            rejected.response().release();
        } else if (msg instanceof S3UploadStreamer.Streamed streamed) {
            streamed.body().discard();
            streamed.request().release();
        } else {
            ReferenceCountUtil.release(msg);
        }
    }

    private void handle(ChannelHandlerContext ctx, FullHttpRequest request) {
        String requestId = UUID.randomUUID().toString();
        String method = request.method().name().toUpperCase(Locale.ROOT);
        QueryStringDecoder decoder = requestTarget(request.uri());
        PathParts parts = PathParts.parse(decoder.rawPath());
        String resource = decoder.rawPath();

        try {
            if (request.decoderResult().isFailure()) {
                // The HTTP decoder gave up on this message (a malformed chunked body, say) and
                // ignores the rest of the connection: answer and close.
                HttpUtil.setKeepAlive(request, false);
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Malformed HTTP request");
            }
            checkRequestTarget(request.uri());
            if (sts != null && uploadBody == null && S3Sts.isStsRequest(method, parts.bucket())) {
                S3Sts.Response response = sts.handle(request, requestId);
                FullHttpResponse r = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                        HttpResponseStatus.valueOf(response.status()),
                        Unpooled.copiedBuffer(response.xml(), StandardCharsets.UTF_8));
                r.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/xml");
                r.headers().set(HttpHeaderNames.CACHE_CONTROL, "no-store");
                send(ctx, request, r, requestId);
                return;
            }
            Set<String> queryNames = queryNames(decoder, method, parts);
            if (uploadBody != null && request.headers().contains("Authorization")
                    && request.headers().get("x-amz-content-sha256") == null) {
                // The signature would cover a hash of the whole body, which a streamed body does
                // not have before it is read.
                throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "A signed upload over "
                        + config.maxRequestBodyBytes() + " bytes requires x-amz-content-sha256");
            }
            S3Authenticator.S3Auth auth = authenticator.authenticate(request);
            S3Action action = S3Router.route(method, parts.bucket(), parts.key(), queryNames);
            access.authorize(action, parts, auth.principal());
            S3Encryption.rejectUnsupported(action, request.headers());
            dispatch(ctx, request, action, parts, decoder, requestId, auth);
        } catch (S3Exception e) {
            sendError(ctx, request, e.error(), e.getMessage(), resource, requestId, e.condition());
        } catch (RuntimeException e) {
            S3Exception mapped = ErrorMapper.toS3(e);
            if (mapped.error() == S3ErrorCode.INTERNAL_ERROR) {
                LOG.warn("Unexpected error handling {} {} (req {})", method, resource, requestId, e);
            }
            sendError(ctx, request, mapped.error(), mapped.getMessage(), resource, requestId);
        }
    }

    /**
     * The routing view of a request-target. It must parse exactly what SigV4 canonicalizes
     * ({@link SigV4#rawQueryParams}), or a verified request could run an operation other than the
     * one signed: {@code ;} is an ordinary query character (as in S3), not a separator, and no
     * parameter is dropped (the HTTP codec's request-line limit already bounds their number).
     */
    static QueryStringDecoder requestTarget(String uri) {
        return new QueryStringDecoder(uri, StandardCharsets.UTF_8, true, Integer.MAX_VALUE, true);
    }

    /**
     * Rejects request-targets that the router and the SigV4 canonicalization would read
     * differently: a {@code #} (not valid in a request-target; the router would stop at it while
     * the signature covers what follows), raw control or non-ASCII characters, which a URI
     * must percent-encode (RFC 3986), and a query pair with an empty name ({@code ?=acl}), which
     * SigV4 signs as a nameless value but the router would read as an {@code acl} parameter.
     */
    static void checkRequestTarget(String uri) {
        for (int i = 0; i < uri.length(); i++) {
            char c = uri.charAt(i);
            if (c == '#' || c <= 0x20 || c >= 0x7F) {
                throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                        "The request URI must be percent-encoded ASCII without a fragment ('#')");
            }
        }
        int q = uri.indexOf('?');
        if (q >= 0 && (uri.startsWith("=", q + 1) || uri.indexOf("&=", q) >= 0)) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                    "A query parameter in the request URI has an empty name");
        }
    }

    /**
     * Lowercased query parameter names; a malformed percent-escape is a 400, not a 500. The
     * decoder caches its parameters, so later {@code decoder.parameters()} calls cannot throw.
     */
    private static Set<String> queryNames(QueryStringDecoder decoder, String method, PathParts parts) {
        Map<String, List<String>> parameters;
        try {
            parameters = decoder.parameters();
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                    "Malformed percent-escape in request query string");
        }
        boolean hasUploadId = parameters.keySet().stream().anyMatch("uploadid"::equalsIgnoreCase);
        Set<String> names = new LinkedHashSet<>();
        parameters.forEach((k, values) -> {
            String name = k.toLowerCase(Locale.ROOT);
            if (!isNullVersionOfObject(method, parts, name, values)
                    && !(!hasUploadId && isFirstPartOfObject(method, parts, name, values))) {
                names.add(name);
            }
        });
        return names;
    }

    /**
     * Objects are unversioned, so the live object is the {@code "null"} version (as
     * ListObjectVersions reports it, and as AWS treats unversioned buckets): {@code versionId=null}
     * on GET/HEAD/DELETE of an object addresses the live object. Any other version id stays a
     * subresource and routes to UNSUPPORTED.
     */
    private static boolean isNullVersionOfObject(String method, PathParts parts, String name,
                                                 List<String> values) {
        return "versionid".equals(name) && parts.key() != null && !parts.key().isEmpty()
                && ("GET".equals(method) || "HEAD".equals(method) || "DELETE".equals(method))
                && !values.isEmpty() && values.stream().allMatch("null"::equals);
    }

    /**
     * GET/HEAD {@code ?partNumber=1} (without {@code uploadId}, which the caller checks) reads part 1
     * of an object. Objects do not retain their part layout, so every object is served as a single
     * part: part 1 is the whole object, with no {@code x-amz-mp-parts-count}, which multipart
     * downloaders (e.g. the AWS SDK for Java v2 multipart client) read as a one-part object. Other
     * part numbers stay a subresource and route to UNSUPPORTED rather than returning the whole
     * object as some other part.
     */
    private static boolean isFirstPartOfObject(String method, PathParts parts, String name,
                                               List<String> values) {
        return "partnumber".equals(name) && parts.key() != null && !parts.key().isEmpty()
                && ("GET".equals(method) || "HEAD".equals(method))
                && values.size() == 1 && "1".equals(values.get(0));
    }

    private void dispatch(ChannelHandlerContext ctx, FullHttpRequest request, S3Action action,
                          PathParts parts, QueryStringDecoder decoder, String requestId,
                          S3Authenticator.S3Auth auth) {
        Principal principal = auth.principal();
        switch (action) {
            case LIST_BUCKETS -> {
                // Anonymous sees an empty list (RGW-compatible); others see only the Boxes they own
                // (ListAllMyBuckets is ownership-scoped, not READ-scoped).
                List<String> visible = principal.isAnonymous() && access.enabled() ? List.of()
                        : store.listBoxes().stream()
                                .filter(box -> access.owns(box, principal)).toList();
                sendXml(ctx, request, HttpResponseStatus.OK, S3Xml.listAllMyBuckets(visible),
                        requestId);
            }
            case CREATE_BUCKET -> {
                store.createBox(parts.bucket());
                // A re-created bucket must not inherit the ACL cached for a deleted namesake.
                access.invalidate(parts.bucket());
                // The S3 creator owns the bucket; the node seeded the gateway's own principal, so
                // overwrite with the end user + any canned ACL. Best-effort consistency: a crash
                // in between leaves a gateway-owned bucket an operator can re-own.
                if (access.enabled() && !principal.isAnonymous()) {
                    store.setBoxAcl(parts.bucket(), new BoxAcl(principal,
                            S3AccessControl.cannedGrants(request.headers().get("x-amz-acl"))));
                    access.invalidate(parts.bucket());
                }
                FullHttpResponse r = empty(HttpResponseStatus.OK);
                r.headers().set(HttpHeaderNames.LOCATION, "/" + parts.bucket());
                send(ctx, request, r, requestId);
            }
            case DELETE_BUCKET -> {
                try {
                    store.deleteBox(parts.bucket());
                } finally {
                    // Drop the cached ACL whether or not the delete succeeded: either way the
                    // cached entry may no longer describe the Box (issue #241).
                    access.invalidate(parts.bucket());
                }
                send(ctx, request, empty(HttpResponseStatus.NO_CONTENT), requestId);
            }
            case HEAD_BUCKET -> {
                if (store.headBox(parts.bucket())) {
                    send(ctx, request, empty(HttpResponseStatus.OK), requestId);
                } else {
                    sendError(ctx, request, S3ErrorCode.NO_SUCH_BUCKET, null, "/" + parts.bucket(), requestId);
                }
            }
            case LIST_OBJECTS -> listObjects(ctx, request, parts.bucket(), decoder, requestId);
            case LIST_MULTIPART_UPLOADS -> listMultipartUploads(ctx, request, parts.bucket(), decoder, requestId);
            case CREATE_MULTIPART_UPLOAD -> createMultipartUpload(ctx, request, parts, requestId);
            case UPLOAD_PART -> uploadPart(ctx, request, parts, decoder, requestId, auth);
            case COMPLETE_MULTIPART_UPLOAD ->
                    completeMultipartUpload(ctx, request, parts, decoder, requestId, auth);
            case ABORT_MULTIPART_UPLOAD -> abortMultipartUpload(ctx, request, parts, decoder, requestId);
            case LIST_PARTS -> listParts(ctx, request, parts, decoder, requestId);
            case LIST_OBJECT_VERSIONS -> listObjectVersions(ctx, request, parts.bucket(), decoder, requestId);
            case DELETE_OBJECTS -> deleteObjects(ctx, request, parts.bucket(), requestId, auth);
            case GET_BUCKET_LOCATION -> {
                requireBucket(parts.bucket());
                sendXml(ctx, request, HttpResponseStatus.OK,
                        S3Xml.locationConstraint(config.region()), requestId);
            }
            case GET_BUCKET_VERSIONING -> {
                requireBucket(parts.bucket());
                sendXml(ctx, request, HttpResponseStatus.OK,
                        S3Xml.versioningConfiguration(), requestId);
            }
            case GET_BUCKET_ACL -> getBucketAcl(ctx, request, parts, requestId);
            case PUT_BUCKET_ACL -> putBucketAcl(ctx, request, parts, requestId, auth);
            case GET_OBJECT_ACL -> getObjectAcl(ctx, request, parts, requestId);
            case PUT_OBJECT_ACL -> putObjectAcl(ctx, request, parts, requestId, auth);
            case GET_OBJECT_TAGGING -> getObjectTagging(ctx, request, parts, requestId);
            case PUT_OBJECT_TAGGING -> putObjectTagging(ctx, request, parts, requestId, auth);
            case DELETE_OBJECT_TAGGING -> {
                requireKey(parts);
                store.setCandyTags(parts.bucket(), parts.key(), ObjectTags.EMPTY);
                send(ctx, request, empty(HttpResponseStatus.NO_CONTENT), requestId);
            }
            case PUT_OBJECT -> putOrCopy(ctx, request, parts, requestId, auth);
            case GET_OBJECT -> getObject(ctx, request, parts, decoder, requestId, auth);
            case HEAD_OBJECT -> headObject(ctx, request, parts, decoder, requestId, auth);
            case DELETE_OBJECT -> {
                deleteObjectIdempotent(parts.bucket(), parts.key(),
                        S3Preconditions.destination(request.headers()));
                send(ctx, request, empty(HttpResponseStatus.NO_CONTENT), requestId);
            }
            case UNSUPPORTED -> sendError(ctx, request, S3ErrorCode.NOT_IMPLEMENTED, null,
                    decoder.rawPath(), requestId);
            default -> sendError(ctx, request, S3ErrorCode.NOT_IMPLEMENTED, null, decoder.rawPath(), requestId);
        }
    }

    /**
     * Canned bucket subresources carry no stored state, so they check existence explicitly
     * instead of relying on the (cached, possibly stale) ACL lookup in authorization.
     */
    private void requireBucket(String bucket) {
        if (!store.headBox(bucket)) {
            throw new S3Exception(S3ErrorCode.NO_SUCH_BUCKET, null);
        }
    }

    // ---- ACLs --------------------------------------------------------------------------------

    private void getBucketAcl(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                              String requestId) {
        requireBucket(parts.bucket());
        String xml = store.getBoxAcl(parts.bucket())
                .map(acl -> renderPolicy(acl.owner().toString(), acl.grants()))
                .orElseGet(S3Xml::accessControlPolicy); // legacy Box: the canned full-control doc
        sendXml(ctx, request, HttpResponseStatus.OK, xml, requestId);
    }

    private void putBucketAcl(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                              String requestId, S3Authenticator.S3Auth auth) {
        requireBucket(parts.bucket());
        java.util.Optional<BoxAcl> current = store.getBoxAcl(parts.bucket());
        Principal owner = current.map(BoxAcl::owner)
                .orElseGet(() -> auth.principal().isAnonymous() ? null : auth.principal());
        if (owner == null) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "This bucket has no owner; an authenticated principal must set the ACL");
        }
        store.setBoxAcl(parts.bucket(),
                new BoxAcl(owner, requestedGrants(request, auth)));
        access.invalidate(parts.bucket());
        send(ctx, request, empty(HttpResponseStatus.OK), requestId);
    }

    private void getObjectAcl(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                              String requestId) {
        requireKey(parts);
        ObjectAcl acl = store.getCandyAcl(parts.bucket(), parts.key());
        String ownerId = acl.owner() != null ? acl.owner()
                : store.getBoxAcl(parts.bucket()).map(b -> b.owner().toString()).orElse("candybox");
        sendXml(ctx, request, HttpResponseStatus.OK, renderPolicy(ownerId, acl.grants()),
                requestId);
    }

    private void putObjectAcl(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                              String requestId, S3Authenticator.S3Auth auth) {
        requireKey(parts);
        ObjectAcl current = store.getCandyAcl(parts.bucket(), parts.key());
        String owner = current.owner() != null ? current.owner()
                : (auth.principal().isAnonymous() ? null : auth.principal().toString());
        store.setCandyAcl(parts.bucket(), parts.key(),
                new ObjectAcl(owner, requestedGrants(request, auth)));
        send(ctx, request, empty(HttpResponseStatus.OK), requestId);
    }

    // ---- object tagging ----------------------------------------------------------------------

    /** GetObjectTagging: the tag set from a HEAD, so it needs READ like HeadObject. */
    private void getObjectTagging(ChannelHandlerContext ctx, FullHttpRequest request,
                                  PathParts parts, String requestId) {
        requireKey(parts);
        CandyInfo info = store.headCandy(parts.bucket(), parts.key());
        sendXml(ctx, request, HttpResponseStatus.OK, S3Xml.tagging(info.tags().values()),
                requestId);
    }

    /** PutObjectTagging: replaces the whole tag set; the ETag and Last-Modified are unchanged. */
    private void putObjectTagging(ChannelHandlerContext ctx, FullHttpRequest request,
                                  PathParts parts, String requestId, S3Authenticator.S3Auth auth) {
        requireKey(parts);
        ObjectTags tags = S3Tagging.fromXml(bodyBytes(request, auth));
        store.setCandyTags(parts.bucket(), parts.key(), tags);
        send(ctx, request, empty(HttpResponseStatus.OK), requestId);
    }

    /** The grants a PUT ?acl asks for: the {@code x-amz-acl} canned header, else the XML body. */
    private List<Grant> requestedGrants(FullHttpRequest request, S3Authenticator.S3Auth auth) {
        String canned = request.headers().get("x-amz-acl");
        if (canned != null && !canned.isBlank()) {
            return S3AccessControl.cannedGrants(canned);
        }
        byte[] body = bodyBytes(request, auth);
        if (body.length == 0) {
            return List.of();
        }
        S3RequestXml.AccessControlPolicyBody parsed =
                S3RequestXml.parseAccessControlPolicy(body);
        List<Grant> grants = new ArrayList<>();
        for (S3RequestXml.AclGrant g : parsed.grants()) {
            String grantee = S3AccessControl.granteeFromS3(g.groupUri(), g.canonicalId());
            grants.add(new Grant(grantee, S3AccessControl.s3Permission(g.permission())));
        }
        return grants;
    }

    private static String renderPolicy(String ownerId, List<Grant> grants) {
        List<S3Xml.AclGrant> rows = new ArrayList<>();
        // The owner always renders as FULL_CONTROL, like S3.
        rows.add(new S3Xml.AclGrant(null, ownerId, "FULL_CONTROL"));
        for (Grant grant : grants) {
            String groupUri = switch (grant.grantee()) {
                case Grant.ALL_USERS -> S3AccessControl.ALL_USERS_URI;
                case Grant.AUTHENTICATED_USERS -> S3AccessControl.AUTHENTICATED_USERS_URI;
                default -> null;
            };
            String canonicalId = groupUri == null ? grant.grantee() : null;
            for (String permission : S3AccessControl.s3PermissionNames(grant)) {
                rows.add(new S3Xml.AclGrant(groupUri, canonicalId, permission));
            }
        }
        return S3Xml.accessControlPolicy(ownerId, rows);
    }

    // ---- objects ---------------------------------------------------------------------------

    private void putOrCopy(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                           String requestId, S3Authenticator.S3Auth auth) {
        String copySource = request.headers().get("x-amz-copy-source");
        if (copySource != null && !copySource.isBlank()) {
            copyObject(ctx, request, parts, copySource, requestId, auth);
            return;
        }
        if (uploadBody != null) {
            streamedPut(ctx, request, parts, requestId, auth);
            return;
        }
        VerifiedUpload verified = verifiedUpload(request, auth);
        S3Authenticator.VerifiedPayload upload = verified.payload();
        byte[] body = upload.payload();
        if (body.length > config.maxRequestBodyBytes()) {
            throw new S3Exception(S3ErrorCode.ENTITY_TOO_LARGE, "Object exceeds the maximum of "
                    + config.maxRequestBodyBytes() + " bytes for a single PUT; use multipart upload");
        }
        String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
        if (contentType == null || contentType.isBlank()) {
            contentType = "application/octet-stream";
        }
        S3Checksums.Echo checksum = S3Checksums.verifyUploadHeaders(request.headers(), body,
                upload.trailers());
        Map<String, String> userMeta = userMetadata(request);
        ObjectHeaders headers = objectHeaders(request);
        ObjectTags tags = S3Tagging.fromHeader(request.headers());
        CandyPrecondition precondition = S3Preconditions.destination(request.headers());
        String storedType = contentType;
        putIfAbsentAware(() -> {
            store.putCandy(parts.bucket(), parts.key(), body, storedType, userMeta, headers, tags,
                    ownerOf(auth), cannedGrantTexts(request), precondition);
            return null;
        });

        FullHttpResponse r = empty(HttpResponseStatus.OK);
        // The MD5 of the body: the ETag the node stores for it (AWS SDK v1 checks it on PutObject).
        // Reuse the digest of the Content-MD5 check when there was one.
        r.headers().set(HttpHeaderNames.ETAG,
                verified.md5() != null ? Etag.ofMd5(verified.md5()) : Etag.ofBody(body));
        echoChecksum(r, checksum);
        send(ctx, request, r, requestId);
    }

    /**
     * PutObject of a body larger than one frame (#248): streamed to the key's owner while it is
     * verified ({@link S3UploadBody}); the owner publishes it only after the body ended and every
     * check passed.
     */
    private void streamedPut(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                             String requestId, S3Authenticator.S3Auth auth) {
        String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
        if (contentType == null || contentType.isBlank()) {
            contentType = "application/octet-stream";
        }
        Map<String, String> userMeta = userMetadata(request);
        ObjectHeaders headers = objectHeaders(request);
        ObjectTags tags = S3Tagging.fromHeader(request.headers());
        CandyPrecondition precondition = S3Preconditions.destination(request.headers());
        S3UploadBody upload = new S3UploadBody(uploadBody, request.headers(), auth,
                config.maxUploadBodyBytes());
        String storedType = contentType;
        putIfAbsentAware(() -> nodeStream(() -> {
            store.putCandyStream(parts.bucket(), parts.key(), upload, storedType, userMeta,
                    headers, tags, ownerOf(auth), cannedGrantTexts(request), precondition);
            return null;
        }));
        FullHttpResponse r = empty(HttpResponseStatus.OK);
        r.headers().set(HttpHeaderNames.ETAG, Etag.ofMd5(upload.md5()));
        echoChecksum(r, upload.echo());
        send(ctx, request, r, requestId);
    }

    /**
     * Runs a streamed upload against its node. A node connection that fails mid-stream (an owner
     * restart, or a node that predates the streaming opcodes and drops the connection on them)
     * is a retriable {@code 503 ServiceUnavailable}, not a {@code 500}. Nothing is published
     * unless the commit itself was applied: a connection lost during the commit RPC leaves that
     * unknown, so a retry with {@code If-None-Match: *} may then get 412. Deterministic protocol
     * errors (an oversized frame, a codec error) carry no I/O cause and stay {@code 500}.
     */
    private static <T> T nodeStream(java.util.function.Supplier<T> call) {
        try {
            return call.get();
        } catch (me.predatorray.candybox.protocol.ProtocolException e) {
            if (!isConnectionFailure(e)) {
                throw e;
            }
            throw new S3Exception(S3ErrorCode.SERVICE_UNAVAILABLE,
                    "The node connection failed during a streamed upload; retry the upload", e);
        }
    }

    /** Whether {@code e} was caused by the node connection (an I/O failure or timeout). */
    static boolean isConnectionFailure(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof java.io.IOException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Runs a PutObject / CompleteMultipartUpload write. S3 answers {@code If-Match} against a
     * missing key on these two APIs with 404 NoSuchKey rather than 412; every other failed
     * precondition is 412 PreconditionFailed (see {@link ErrorMapper}).
     */
    private static <T> T putIfAbsentAware(java.util.function.Supplier<T> write) {
        try {
            return write.get();
        } catch (PreconditionFailedException e) {
            if (e.targetAbsent()) {
                throw new S3Exception(S3ErrorCode.NO_SUCH_KEY, S3ErrorCode.NO_SUCH_KEY.defaultMessage(), e);
            }
            throw e;
        }
    }

    /** The owner a write stamps: the authenticated S3 user, or null when anonymous. */
    private static String ownerOf(S3Authenticator.S3Auth auth) {
        return auth.principal().isAnonymous() ? null : auth.principal().toString();
    }

    /** The {@code x-amz-acl} canned grants in the wire text form. */
    private static List<String> cannedGrantTexts(FullHttpRequest request) {
        return S3AccessControl.cannedGrants(request.headers().get("x-amz-acl")).stream()
                .map(Grant::toText).toList();
    }

    private void copyObject(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                            String copySource, String requestId, S3Authenticator.S3Auth auth) {
        PathParts src = parseCopySource(copySource);
        if (!src.bucket().equals(parts.bucket())) {
            // Candybox copyCandy is intra-Box only; cross-bucket copy is deferred (plan §16).
            throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED, "Cross-bucket copy is not supported");
        }
        boolean replaceMetadata = metadataDirectiveIsReplace(request);
        // x-amz-tagging-directive is independent of the metadata directive: REPLACE takes this
        // request's x-amz-tagging (none clears the tags), COPY keeps the source's.
        ObjectTags replacementTags = S3Tagging.directiveIsReplace(request.headers())
                ? S3Tagging.fromHeader(request.headers()) : null;
        // Per S3 the requester owns the copy; check READ on the source (Box ACL or object grant).
        if (access.enabled()) {
            access.authorize(S3Action.GET_OBJECT, new PathParts(src.bucket(), src.key()),
                    auth.principal());
        }
        if (!replaceMetadata && src.key().equals(parts.key())) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "This copy request is illegal "
                    + "because it is trying to copy an object to itself without changing the "
                    + "object's metadata, storage class, website redirect location or "
                    + "encryption attributes.");
        }
        CandyInfo info;
        if (replacementTags != null) {
            info = store.copyCandyReplacingTags(parts.bucket(), src.key(), parts.key(),
                    ownerOf(auth), cannedGrantTexts(request),
                    S3Preconditions.destination(request.headers()),
                    S3Preconditions.copySource(request.headers()),
                    replaceMetadata ? requestContentType(request) : null,
                    replaceMetadata ? userMetadata(request) : null,
                    replaceMetadata ? objectHeaders(request) : ObjectHeaders.EMPTY,
                    replacementTags);
        } else if (replaceMetadata) {
            // REPLACE: the copy takes this request's Content-Type, x-amz-meta-* and standard
            // object headers (Cache-Control, ...), as a PUT would; COPY keeps the source's.
            // It may target its own source: that is S3's way to update metadata in place.
            info = store.copyCandyReplacingMetadata(parts.bucket(), src.key(), parts.key(),
                    ownerOf(auth), cannedGrantTexts(request),
                    S3Preconditions.destination(request.headers()),
                    S3Preconditions.copySource(request.headers()), requestContentType(request),
                    userMetadata(request), objectHeaders(request));
        } else {
            info = store.copyCandy(parts.bucket(), src.key(), parts.key(), ownerOf(auth),
                    cannedGrantTexts(request), S3Preconditions.destination(request.headers()),
                    S3Preconditions.copySource(request.headers()));
        }
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.copyObjectResult(Etag.unquoted(info), info.createdAtMillis()), requestId);
    }

    /** {@code x-amz-metadata-directive}: {@code COPY} (the default) or {@code REPLACE}. */
    private static boolean metadataDirectiveIsReplace(FullHttpRequest request) {
        String directive = request.headers().get("x-amz-metadata-directive");
        if (directive == null || directive.isBlank() || directive.trim().equals("COPY")) {
            return false;
        }
        if (directive.trim().equals("REPLACE")) {
            return true;
        }
        throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Unknown metadata directive.");
    }

    /** The request's Content-Type, defaulting like S3 when absent. */
    private static String requestContentType(FullHttpRequest request) {
        String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
        return contentType == null || contentType.isBlank() ? "application/octet-stream" : contentType;
    }

    /**
     * Serves the whole object (200) or a {@code Range: bytes=…} window (206). An unparseable header
     * that doesn't start with {@code bytes=} is ignored per RFC 9110 §14.2 and served as a full 200;
     * multi-range is {@link S3ErrorCode#NOT_IMPLEMENTED}.
     *
     * <p>Headers come from one HEAD; the body is read as range slices of at most
     * {@link #streamChunkBytes} (one node frame), each checked against that HEAD's ETag (CRC32C)
     * and length. A window that needs several slices is streamed; if the content changes mid-stream
     * the connection is closed rather than return mixed bytes. The check is content-based: an
     * overwrite with identical bytes but new metadata is served with the HEAD's (older) headers.
     *
     * <p>The {@code If-*} preconditions ({@link S3Preconditions}) are evaluated against that same
     * HEAD, before the {@code Range} header is parsed or applied (RFC 9110 §13.2.2), so a 412/304
     * wins over a 416. Because every slice is checked against the HEAD the preconditions passed on,
     * a satisfied {@code If-Match} keeps the whole (ranged) body to the same content, as far as its
     * CRC32C and length can tell (not a locator-version check: a same-length overwrite with a
     * colliding CRC32C would pass); a change before the first byte is sent re-evaluates the
     * preconditions on the retry.
     */
    private void getObject(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                           QueryStringDecoder decoder, String requestId, S3Authenticator.S3Auth auth) {
        requireKey(parts);
        Map<String, String> overrides = responseOverrides(decoder, auth);
        for (int attempt = 1; ; attempt++) {
            try {
                getObjectOnce(ctx, request, parts, overrides, requestId);
                return;
            } catch (ObjectChangedException e) {
                if (attempt == MAX_GET_ATTEMPTS) {
                    throw new S3Exception(S3ErrorCode.SERVICE_UNAVAILABLE,
                            "Object kept changing while being read; retry", e);
                }
            }
        }
    }

    private void getObjectOnce(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                               Map<String, String> overrides, String requestId) {
        CandyInfo info = store.headCandy(parts.bucket(), parts.key());
        if (notModified(ctx, request, info, requestId)) {
            return;
        }
        String rangeHeader = request.headers().get(HttpHeaderNames.RANGE);
        ParsedRange range = rangeHeader == null || rangeHeader.isBlank() ? null : parseRange(rangeHeader);
        long total = info.contentLength();
        long first;
        long last;
        if (range == null) {
            first = 0;
            last = total - 1;
        } else {
            if (range.firstByte < 0) {
                first = Math.max(total - range.lastByte, 0);
                last = total - 1;
            } else {
                first = range.firstByte;
                last = range.lastByte < 0 ? total - 1 : Math.min(range.lastByte, total - 1);
            }
            if (total == 0 || first >= total) {
                throw new S3Exception(S3ErrorCode.INVALID_RANGE, "Range is not satisfiable (object length "
                        + total + ")");
            }
        }
        long length = last - first + 1;
        int chunk = streamChunkBytes();
        // The first slice is read before any header is written, so a failure still gets a proper error.
        byte[] firstSlice = length == 0 ? new byte[0]
                : readSlice(parts, first, Math.min(last, first + chunk - 1), info);
        HttpResponseStatus status = range == null ? HttpResponseStatus.OK
                : HttpResponseStatus.PARTIAL_CONTENT;
        if (firstSlice.length == length) {
            FullHttpResponse r = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status,
                    Unpooled.wrappedBuffer(firstSlice));
            applyObjectHeaders(r, info, range, first, last, overrides);
            send(ctx, request, r, requestId);
            return;
        }

        HttpResponse head = new DefaultHttpResponse(HttpVersion.HTTP_1_1, status);
        applyObjectHeaders(head, info, range, first, last, overrides);
        head.headers().set("x-amz-request-id", requestId);
        head.headers().set(HttpHeaderNames.SERVER, "Candybox");
        head.headers().set(HttpHeaderNames.CONTENT_LENGTH, length);
        boolean keepAlive = HttpUtil.isKeepAlive(request);
        head.headers().set(HttpHeaderNames.CONNECTION,
                keepAlive ? HttpHeaderValues.KEEP_ALIVE : HttpHeaderValues.CLOSE);
        streaming = true;
        ctx.channel().config().setAutoRead(false); // bound what a pipelining client can queue
        ctx.write(head);
        ChannelFuture written = ctx.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(firstSlice)));
        long offset = first + firstSlice.length;
        byte[] next = readSliceOrAbort(ctx, parts, offset, last, chunk, info, requestId);
        if (next != null) {
            streamAfter(ctx, written, parts, info, next, offset, last, chunk, keepAlive, requestId);
        }
    }

    /**
     * Once {@code pending} is on the wire, writes {@code slice} (at {@code offset}) and fetches the
     * one after it while that write is in flight; the end of the window writes the last content.
     * Each step runs as its own task on this handler's executor, so a client that reads slowly or
     * not at all holds at most two slices of memory, never a worker thread.
     */
    private void streamAfter(ChannelHandlerContext ctx, ChannelFuture pending, PathParts parts,
                             CandyInfo info, byte[] slice, long offset, long last, int chunk,
                             boolean keepAlive, String requestId) {
        pending.addListener(f -> ctx.executor().execute(() -> {
            if (!f.isSuccess()) {
                streamAborted(ctx); // the client went away
                return;
            }
            if (offset > last) {
                ChannelFuture done = ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT);
                if (keepAlive) {
                    streamEnded(ctx);
                } else {
                    closing = true;
                    abandon();
                    done.addListener(ChannelFutureListener.CLOSE);
                }
                return;
            }
            ChannelFuture written = ctx.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(slice)));
            long nextOffset = offset + slice.length;
            byte[] next = readSliceOrAbort(ctx, parts, nextOffset, last, chunk, info, requestId);
            if (next != null) {
                streamAfter(ctx, written, parts, info, next, nextOffset, last, chunk, keepAlive,
                        requestId);
            }
        }));
    }

    /**
     * The slice starting at {@code offset} (empty past the window's end), or {@code null} after
     * closing the connection because it could not be read as the version already promised.
     */
    private byte[] readSliceOrAbort(ChannelHandlerContext ctx, PathParts parts, long offset, long last,
                                    int chunk, CandyInfo info, String requestId) {
        if (offset > last) {
            return new byte[0];
        }
        try {
            return readSlice(parts, offset, Math.min(last, offset + chunk - 1), info);
        } catch (RuntimeException e) {
            LOG.warn("Aborting GET {}/{} at byte {} (req {}): {}", parts.bucket(), parts.key(), offset,
                    requestId, e.toString());
            streamAborted(ctx);
            return null;
        }
    }

    /** Reads {@code [first, last]}, failing with {@link ObjectChangedException} if it is no longer
     * the version {@code info} describes. */
    private byte[] readSlice(PathParts parts, long first, long last, CandyInfo info) {
        RangeBytes slice;
        try {
            slice = store.getCandyRange(parts.bucket(), parts.key(), first, last);
        } catch (IllegalArgumentException e) {
            throw new ObjectChangedException();
        } catch (RuntimeException e) {
            S3ErrorCode code = ErrorMapper.toS3(e).error();
            if (code == S3ErrorCode.NO_SUCH_KEY || code == S3ErrorCode.INVALID_RANGE) {
                throw new ObjectChangedException(); // deleted, or shrank below the window
            }
            if (code == S3ErrorCode.ENTITY_TOO_LARGE) {
                throw new S3Exception(S3ErrorCode.INTERNAL_ERROR, "A node refused a "
                        + (last - first + 1) + "-byte slice; the gateway's max.frame.size.bytes ("
                        + config.maxFrameSizeBytes() + ") must not exceed the nodes'", e);
            }
            throw e;
        }
        if (slice.crc32c() != info.crc32c() || slice.totalLength() != info.contentLength()
                || slice.data().length != last - first + 1) {
            throw new ObjectChangedException();
        }
        return slice.data();
    }

    /** One node frame's worth of object bytes, capped so a GET holds a bounded buffer. */
    private int streamChunkBytes() {
        return Math.max(1, Math.min(MAX_STREAM_CHUNK_BYTES,
                Message.maxInlineDataBytes(config.maxFrameSizeBytes())));
    }

    private static final class ObjectChangedException extends RuntimeException {
        ObjectChangedException() {
            super(null, null, false, false);
        }
    }

    /**
     * Parses an HTTP {@code Range} header value, returning the parsed bounds or {@code null} for an
     * unparseable header (RFC fallback to full 200). A multi-range header throws
     * {@link S3ErrorCode#NOT_IMPLEMENTED} — Candybox v1 does not implement
     * {@code multipart/byteranges}.
     */
    private static ParsedRange parseRange(String headerValue) {
        String v = headerValue.trim();
        if (!v.toLowerCase(Locale.ROOT).startsWith("bytes=")) {
            return null;
        }
        String spec = v.substring("bytes=".length()).trim();
        if (spec.indexOf(',') >= 0) {
            throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                    "Multi-range requests are not supported");
        }
        int dash = spec.indexOf('-');
        if (dash < 0) {
            return null;
        }
        String left = spec.substring(0, dash).trim();
        String right = spec.substring(dash + 1).trim();
        try {
            if (left.isEmpty() && right.isEmpty()) {
                return null;
            }
            if (left.isEmpty()) {
                long n = Long.parseLong(right);
                if (n <= 0) {
                    throw new S3Exception(S3ErrorCode.INVALID_RANGE, "Range " + headerValue
                            + " is not satisfiable");
                }
                return new ParsedRange(-1, n); // suffix
            }
            long first = Long.parseLong(left);
            if (first < 0) {
                throw new S3Exception(S3ErrorCode.INVALID_RANGE, "Range " + headerValue
                        + " is not satisfiable");
            }
            long last = right.isEmpty() ? -1 : Long.parseLong(right);
            if (last >= 0 && last < first) {
                throw new S3Exception(S3ErrorCode.INVALID_RANGE, "Range " + headerValue
                        + " is not satisfiable");
            }
            return new ParsedRange(first, last);
        } catch (NumberFormatException nfe) {
            return null;
        }
    }

    private record ParsedRange(long firstByte, long lastByte) {
    }

    private void headObject(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                            QueryStringDecoder decoder, String requestId,
                            S3Authenticator.S3Auth auth) {
        requireKey(parts);
        Map<String, String> overrides = responseOverrides(decoder, auth);
        CandyInfo info = store.headCandy(parts.bucket(), parts.key());
        if (notModified(ctx, request, info, requestId)) {
            return;
        }
        FullHttpResponse r = empty(HttpResponseStatus.OK);
        applyObjectHeaders(r, info, overrides);
        // HEAD carries the headers (incl. Content-Length) but no body.
        r.headers().set(HttpHeaderNames.CONTENT_LENGTH, Long.toString(info.contentLength()));
        send(ctx, request, r, requestId, true);
    }

    /**
     * Evaluates the GET/HEAD preconditions against {@code info}: throws the 412 when one fails, and
     * answers 304 Not Modified (the ETag and Last-Modified validators, no body) and returns true when
     * the client's copy is current. Returns false when the object should be served.
     */
    private boolean notModified(ChannelHandlerContext ctx, FullHttpRequest request, CandyInfo info,
                                String requestId) {
        String etag = Etag.of(info);
        if (S3Preconditions.evaluateRead(request.headers(), etag, info.createdAtMillis())
                == S3Preconditions.Outcome.PROCEED) {
            return false;
        }
        FullHttpResponse r = empty(HttpResponseStatus.NOT_MODIFIED);
        r.headers().set(HttpHeaderNames.ETAG, etag);
        r.headers().set(HttpHeaderNames.LAST_MODIFIED, httpDate(info.createdAtMillis()));
        // RFC 9110 §15.4.5: a 304 repeats the Cache-Control and Expires a 200 would carry.
        for (String name : List.of(ObjectHeaders.CACHE_CONTROL, ObjectHeaders.EXPIRES)) {
            String value = info.headers().get(name);
            if (value != null) {
                r.headers().set(name, value);
            }
        }
        send(ctx, request, r, requestId);
        return true;
    }

    private void applyObjectHeaders(HttpResponse r, CandyInfo info, ParsedRange range, long first,
                                    long last, Map<String, String> overrides) {
        applyObjectHeaders(r, info, overrides);
        if (range != null) {
            r.headers().set(HttpHeaderNames.CONTENT_RANGE,
                    "bytes " + first + "-" + last + "/" + info.contentLength());
        }
    }

    /**
     * The object's stored headers, then the {@code response-*} overrides of a GET/HEAD, which
     * replace (or add) the matching response header without changing the object.
     */
    private void applyObjectHeaders(HttpResponse r, CandyInfo info, Map<String, String> overrides) {
        String contentType = info.contentType();
        r.headers().set(HttpHeaderNames.CONTENT_TYPE,
                (contentType == null || contentType.isBlank()) ? "application/octet-stream" : contentType);
        r.headers().set(HttpHeaderNames.ETAG, Etag.of(info));
        r.headers().set(HttpHeaderNames.LAST_MODIFIED, httpDate(info.createdAtMillis()));
        r.headers().set(HttpHeaderNames.ACCEPT_RANGES, "bytes");
        for (String name : ObjectHeaders.STANDARD) {
            String value = info.headers().get(name);
            if (value != null) {
                r.headers().set(name, value);
            }
        }
        if (info.userMetadata() != null) {
            info.userMetadata().forEach((k, v) -> r.headers().set(META_PREFIX + k, v));
        }
        if (!info.tags().isEmpty()) {
            r.headers().set(S3Tagging.COUNT_HEADER, Integer.toString(info.tags().size()));
        }
        overrides.forEach((name, value) -> r.headers().set(name, value));
    }

    /** {@code response-<header>} query parameter to the response header it overrides. */
    private static final Map<String, String> RESPONSE_OVERRIDES = Map.of(
            "response-content-type", "content-type",
            "response-content-language", ObjectHeaders.CONTENT_LANGUAGE,
            "response-expires", ObjectHeaders.EXPIRES,
            "response-cache-control", ObjectHeaders.CACHE_CONTROL,
            "response-content-disposition", ObjectHeaders.CONTENT_DISPOSITION,
            "response-content-encoding", ObjectHeaders.CONTENT_ENCODING);

    /**
     * The GetObject/HeadObject {@code response-*} overrides (parameter names are case-sensitive,
     * as in S3). Like AWS, an anonymous request on a gateway that verifies signatures may not use
     * them (400 InvalidRequest); header-signed and presigned requests may. With signature checks
     * disabled every request is anonymous, so the overrides are honoured.
     */
    private Map<String, String> responseOverrides(QueryStringDecoder decoder,
                                                  S3Authenticator.S3Auth auth) {
        Map<String, String> overrides = new LinkedHashMap<>();
        decoder.parameters().forEach((name, values) -> {
            String header = RESPONSE_OVERRIDES.get(name);
            if (header != null && !values.isEmpty()) {
                // A CR/LF or other control character cannot go into a response header; refuse it
                // here as a client error rather than fail while writing the response.
                if (!ObjectHeaders.isValidHeaderValue(values.get(0))) {
                    throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "The " + name
                            + " value contains a control character.");
                }
                overrides.put(header, values.get(0));
            }
        });
        if (!overrides.isEmpty() && authenticator.enabled() && auth.isAnonymous()) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Request specific response headers cannot be used for anonymous GET requests.");
        }
        return overrides;
    }

    // ---- multipart upload ------------------------------------------------------------------

    private void createMultipartUpload(ChannelHandlerContext ctx, FullHttpRequest request,
                                       PathParts parts, String requestId) {
        requireKey(parts);
        String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
        if (contentType == null || contentType.isBlank()) {
            contentType = "application/octet-stream";
        }
        Map<String, String> userMeta = userMetadata(request);
        String uploadId = store.createMultipartUpload(parts.bucket(), parts.key(), contentType,
                userMeta, objectHeaders(request), S3Tagging.fromHeader(request.headers()));
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.initiateMultipartUploadResult(parts.bucket(), parts.key(), uploadId), requestId);
    }

    private void uploadPart(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                            QueryStringDecoder decoder, String requestId,
                            S3Authenticator.S3Auth auth) {
        requireKey(parts);
        String uploadId = requiredQuery(decoder, "uploadId");
        int partNumber = parseIntQuery(decoder, "partNumber");
        if (partNumber < 1) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "partNumber must be >= 1");
        }
        String copySource = request.headers().get("x-amz-copy-source");
        if (copySource != null && !copySource.isBlank()) {
            uploadPartCopy(ctx, request, parts, uploadId, partNumber, copySource, requestId, auth);
            return;
        }
        if (uploadBody != null) {
            S3UploadBody streamed = new S3UploadBody(uploadBody, request.headers(), auth,
                    config.maxUploadBodyBytes());
            PartUploadInfo info = nodeStream(() -> store.uploadPartStream(parts.bucket(),
                    parts.key(), uploadId, partNumber, streamed));
            FullHttpResponse r = empty(HttpResponseStatus.OK);
            r.headers().set(HttpHeaderNames.ETAG, '"' + Etag.unquoted(info) + '"');
            echoChecksum(r, streamed.echo());
            send(ctx, request, r, requestId);
            return;
        }
        S3Authenticator.VerifiedPayload upload = verifiedPayload(request, auth);
        byte[] body = upload.payload();
        if (body.length > config.maxRequestBodyBytes()) {
            throw new S3Exception(S3ErrorCode.ENTITY_TOO_LARGE,
                    "Part exceeds the maximum of " + config.maxRequestBodyBytes() + " bytes");
        }
        S3Checksums.Echo checksum = S3Checksums.verifyUploadHeaders(request.headers(), body,
                upload.trailers());
        PartUploadInfo info = store.uploadPart(parts.bucket(), parts.key(), uploadId, partNumber,
                body);
        FullHttpResponse r = empty(HttpResponseStatus.OK);
        r.headers().set(HttpHeaderNames.ETAG, '"' + Etag.unquoted(info) + '"');
        echoChecksum(r, checksum);
        send(ctx, request, r, requestId);
    }

    /** Echoes the upload's verified {@code x-amz-checksum-<alg>} like S3 PutObject/UploadPart. */
    private static void echoChecksum(FullHttpResponse r, S3Checksums.Echo checksum) {
        if (checksum != null) {
            r.headers().set(checksum.algorithm().headerName(), checksum.value());
        }
    }

    /**
     * Handles {@code PUT /b/k?partNumber=N&uploadId=…} with an {@code x-amz-copy-source} header
     * (S3 UploadPartCopy). Source is required to be in the same Box; multi-Box copy is rejected
     * with {@link S3ErrorCode#NOT_IMPLEMENTED}, matching the existing {@code CopyObject} rule.
     */
    private void uploadPartCopy(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                                String uploadId, int partNumber, String copySource, String requestId,
                                S3Authenticator.S3Auth auth) {
        PathParts src = parseCopySource(copySource);
        if (!src.bucket().equals(parts.bucket())) {
            throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED, "Cross-bucket UploadPartCopy is not supported");
        }
        if (access.enabled()) {
            access.authorize(S3Action.GET_OBJECT, new PathParts(src.bucket(), src.key()),
                    auth.principal());
        }
        String rangeHeader = request.headers().get("x-amz-copy-source-range");
        long firstByte = -1;
        long lastByte = -1;
        if (rangeHeader != null && !rangeHeader.isBlank()) {
            ParsedRange r = parseRange(rangeHeader);
            if (r == null) {
                throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                        "Malformed x-amz-copy-source-range: " + rangeHeader);
            }
            firstByte = r.firstByte;
            lastByte = r.lastByte;
        }
        PartUploadInfo info;
        try {
            info = store.uploadPartCopy(parts.bucket(), parts.key(), uploadId, partNumber,
                    src.key(), firstByte, lastByte,
                    rangeHeader != null && !rangeHeader.isBlank() ? MIN_RANGE_COPY_SOURCE_BYTES : 0,
                    S3Preconditions.copySource(request.headers()));
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_RANGE, e.getMessage(), e);
        }
        // S3 returns a CopyPartResult XML body for UploadPartCopy.
        long lastModified = System.currentTimeMillis();
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.copyPartResult(Etag.unquoted(info), lastModified), requestId);
    }

    private void completeMultipartUpload(ChannelHandlerContext ctx, FullHttpRequest request,
                                         PathParts parts, QueryStringDecoder decoder,
                                         String requestId, S3Authenticator.S3Auth auth) {
        requireKey(parts);
        String uploadId = requiredQuery(decoder, "uploadId");
        byte[] body = bodyBytes(request, auth);
        S3RequestXml.CompleteMultipartUploadBody parsed = S3RequestXml.parseCompleteMultipart(body);
        List<PartUploadInfo> partList = new ArrayList<>(parsed.parts().size());
        for (S3RequestXml.CompletePart p : parsed.parts()) {
            PartUploadInfo named;
            try {
                named = Etag.parsePartEtag(p.partNumber(), p.etag());
            } catch (S3Exception e) {
                // A supplied ETag outside our format cannot match any uploaded part.
                // Keep missing-field validation separate from part matching.
                if (p.etag() == null) {
                    throw e;
                }
                throw new S3Exception(S3ErrorCode.INVALID_PART, e.getMessage(), e);
            }
            Integer stated = statedCompletePartCrc32c(p);
            if (stated != null && Etag.isCrcForm(named) && stated != named.crc32c()) {
                // A CRC-form part ETag encodes the CRC32C, so a mismatch is known right away.
                throw new S3Exception(S3ErrorCode.INVALID_PART, "The ChecksumCRC32C of part "
                        + p.partNumber() + " does not match the uploaded part.");
            }
            // The node checks the stated CRC32C against the recorded part under its lock, which
            // also covers MD5 part ETags (they do not encode the CRC32C).
            partList.add(named.withChecksumCrc32c(stated));
        }
        CandyInfo info = putIfAbsentAware(() -> store.completeMultipartUpload(parts.bucket(),
                parts.key(), uploadId, partList, ownerOf(auth), cannedGrantTexts(request),
                S3Preconditions.destination(request.headers())));
        String location = "/" + parts.bucket() + "/" + parts.key();
        // The same ETag HEAD/GET/List report: the stored MD5(part MD5s)-N (N = 1 included).
        String etag = Etag.unquoted(info);
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.completeMultipartUploadResult(parts.bucket(), parts.key(), location, etag),
                requestId);
    }

    /**
     * The decoded {@code <ChecksumCRC32C>} of a completed part, or {@code null} if none was given.
     * The store's {@code completeMultipartUpload} checks it against the recorded part CRC32C
     * atomically with the assembly. Other per-part checksum algorithms are not recorded, so they
     * cannot be checked (#261).
     */
    private static Integer statedCompletePartCrc32c(S3RequestXml.CompletePart p) {
        if (p.checksumCrc32c() == null) {
            return null;
        }
        byte[] supplied = S3Checksums.decodeChecksum(S3Checksums.Algorithm.CRC32C,
                p.checksumCrc32c());
        if (supplied == null) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Value for ChecksumCRC32C of part " + p.partNumber() + " is invalid.");
        }
        return ((supplied[0] & 0xff) << 24) | ((supplied[1] & 0xff) << 16)
                | ((supplied[2] & 0xff) << 8) | (supplied[3] & 0xff);
    }

    private void abortMultipartUpload(ChannelHandlerContext ctx, FullHttpRequest request,
                                      PathParts parts, QueryStringDecoder decoder,
                                      String requestId) {
        requireKey(parts);
        String uploadId = requiredQuery(decoder, "uploadId");
        store.abortMultipartUpload(parts.bucket(), parts.key(), uploadId);
        send(ctx, request, empty(HttpResponseStatus.NO_CONTENT), requestId);
    }

    private void listMultipartUploads(ChannelHandlerContext ctx, FullHttpRequest request,
                                      String bucket, QueryStringDecoder decoder, String requestId) {
        Map<String, List<String>> q = decoder.parameters();
        String prefix = first(q, "prefix", "");
        String keyMarker = first(q, "key-marker", null);
        String uploadIdMarker = first(q, "upload-id-marker", null);
        int maxUploads = clampMaxUploads(first(q, "max-uploads", null));

        MultipartListing listing = store.listMultipartUploads(bucket, prefix, keyMarker,
                uploadIdMarker, maxUploads);
        List<S3Xml.UploadRow> rows = new ArrayList<>(listing.uploads().size());
        for (UploadEntry u : listing.uploads()) {
            rows.add(new S3Xml.UploadRow(u.key(), u.uploadId(), u.createdAtMillis()));
        }
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.listMultipartUploadsResult(bucket, prefix, keyMarker, uploadIdMarker,
                        maxUploads, listing.isTruncated(), listing.nextKeyMarker(),
                        listing.nextUploadIdMarker(), rows), requestId);
    }

    private void listParts(ChannelHandlerContext ctx, FullHttpRequest request, PathParts parts,
                           QueryStringDecoder decoder, String requestId) {
        requireKey(parts);
        String uploadId = requiredQuery(decoder, "uploadId");
        Map<String, List<String>> q = decoder.parameters();
        int partNumberMarker;
        try {
            partNumberMarker = Integer.parseInt(first(q, "part-number-marker", "0"));
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Invalid part-number-marker");
        }
        int maxParts = clampMaxUploads(first(q, "max-parts", null));
        PartListing listing = store.listParts(parts.bucket(), parts.key(), uploadId, partNumberMarker,
                maxParts);
        List<S3Xml.PartRow> rows = new ArrayList<>(listing.parts().size());
        for (PartUploadInfo p : listing.parts()) {
            rows.add(new S3Xml.PartRow(p.partNumber(), Etag.unquoted(p), p.partLength()));
        }
        sendXml(ctx, request, HttpResponseStatus.OK,
                S3Xml.listPartsResult(parts.bucket(), parts.key(), uploadId, partNumberMarker,
                        maxParts, listing.isTruncated(), listing.nextPartNumberMarker(), rows),
                requestId);
    }

    private static int clampMaxUploads(String raw) {
        if (raw == null) {
            return DEFAULT_MAX_KEYS;
        }
        try {
            int n = Integer.parseInt(raw);
            if (n < 1) {
                return DEFAULT_MAX_KEYS;
            }
            return Math.min(n, 1000);
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Invalid max-uploads/max-parts");
        }
    }

    private static String requiredQuery(QueryStringDecoder decoder, String name) {
        List<String> values = decoder.parameters().get(name);
        if (values == null || values.isEmpty() || values.get(0).isEmpty()) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Missing required query parameter "
                    + name);
        }
        return values.get(0);
    }

    private static int parseIntQuery(QueryStringDecoder decoder, String name) {
        try {
            return Integer.parseInt(requiredQuery(decoder, name));
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Invalid " + name);
        }
    }

    private void deleteObjectIdempotent(String bucket, String key,
                                        CandyPrecondition precondition) {
        try {
            if (precondition.isNone()) {
                store.deleteCandy(bucket, key);
            } else {
                store.deleteCandy(bucket, key, precondition);
            }
        } catch (PreconditionFailedException e) {
            // Unlike an unconditional delete, an If-Match against a missing key is not a
            // success: AWS documents 412 for general purpose buckets (and OpenDAL expects it).
            // Ceph RGW answers 204 here (s3-tests test_delete_object(s)_if_match, fails_on_aws).
            throw e;
        } catch (RuntimeException e) {
            // DeleteObject is idempotent in S3: a missing key is still a success.
            S3Exception mapped = ErrorMapper.toS3(e);
            if (mapped.error() != S3ErrorCode.NO_SUCH_KEY) {
                throw e;
            }
        }
    }

    // ---- listing ---------------------------------------------------------------------------

    private void listObjects(ChannelHandlerContext ctx, FullHttpRequest request, String bucket,
                             QueryStringDecoder decoder, String requestId) {
        Map<String, List<String>> q = decoder.parameters();
        // ListObjectsV2 is selected by list-type=2; without it this is the V1 ListObjects API, whose
        // pagination cursor is the (plain, non-opaque) `marker` rather than V2's continuation-token.
        boolean v2 = "2".equals(first(q, "list-type", null));
        String prefix = first(q, "prefix", "");
        String delimiter = first(q, "delimiter", null);
        int maxKeys = clampMaxKeys(first(q, "max-keys", null));

        String continuationToken = first(q, "continuation-token", null);
        String startAfterParam = first(q, "start-after", null);
        String marker = first(q, "marker", null);
        String startAfter = v2
                ? (continuationToken != null ? decodeToken(continuationToken) : startAfterParam)
                : marker;

        // The cursor is the page's last row; when that is a common prefix, the next page resumes past
        // every key under it.
        Listing listing = store.listCandies(bucket, prefix, startAfter, delimiter, maxKeys);
        Page page = page(listing, prefix, delimiter);

        String xml;
        if (v2) {
            String nextToken = listing.isTruncated() ? encodeToken(listing.nextStartAfter()) : null;
            xml = S3Xml.listBucketV2(bucket, prefix, delimiter, maxKeys, page.contents(),
                    page.commonPrefixes(), continuationToken, nextToken, startAfterParam);
        } else {
            // S3 only returns NextMarker when a delimiter is in play; otherwise the client resumes from
            // the last returned key. Our resume cursor is exactly that last key, so the two agree.
            String nextMarker = (listing.isTruncated() && delimiter != null) ? listing.nextStartAfter() : null;
            xml = S3Xml.listBucketV1(bucket, prefix, delimiter, maxKeys, page.contents(),
                    page.commonPrefixes(), marker, nextMarker, listing.isTruncated());
        }
        sendXml(ctx, request, HttpResponseStatus.OK, xml, requestId);
    }

    /**
     * ListObjectVersions for the unversioned store: lists each object as its sole latest version. The
     * store has no version dimension, so this reuses {@code listCandies} and pages by {@code key-marker}
     * (the {@code version-id-marker} is irrelevant). Mainly here so version-aware clients — e.g. the
     * s3-tests cleanup, which drains a bucket via {@code list_object_versions} — work against us.
     */
    private void listObjectVersions(ChannelHandlerContext ctx, FullHttpRequest request, String bucket,
                                    QueryStringDecoder decoder, String requestId) {
        Map<String, List<String>> q = decoder.parameters();
        String prefix = first(q, "prefix", "");
        String delimiter = first(q, "delimiter", null);
        int maxKeys = clampMaxKeys(first(q, "max-keys", null));
        String keyMarker = first(q, "key-marker", null);

        Listing listing = store.listCandies(bucket, prefix, keyMarker, delimiter, maxKeys);
        String nextKeyMarker = listing.isTruncated() ? listing.nextStartAfter() : null;
        Page page = page(listing, prefix, delimiter);
        String xml = S3Xml.listVersions(bucket, prefix, delimiter, maxKeys, page.contents(),
                page.commonPrefixes(), keyMarker, nextKeyMarker);
        sendXml(ctx, request, HttpResponseStatus.OK, xml, requestId);
    }

    private record Page(List<S3Xml.Content> contents, List<String> commonPrefixes) {
    }

    /**
     * Splits a listing page into object rows and sorted common prefixes. Nodes roll keys up
     * themselves; an entry that still contains the delimiter after the prefix came from a 0.1 node
     * (mid-upgrade) and is rolled up here. Each row carries the same ETag as a HEAD of the key; a
     * row from a node that predates list content tags ({@code partCount == 0}) carries none.
     */
    private static Page page(Listing listing, String prefix, String delimiter) {
        List<S3Xml.Content> contents = new ArrayList<>(listing.entries().size());
        Set<String> commonPrefixes = new TreeSet<>(CandyKey::compareUtf8);
        commonPrefixes.addAll(listing.commonPrefixes());
        int from = prefix == null ? 0 : prefix.length();
        for (Listing.Entry e : listing.entries()) {
            int idx = delimiter == null || delimiter.isEmpty() ? -1 : e.key().indexOf(delimiter, from);
            if (idx >= 0) {
                commonPrefixes.add(e.key().substring(0, idx + delimiter.length()));
            } else {
                contents.add(new S3Xml.Content(e.key(), e.contentLength(), e.createdAtMillis(),
                        Etag.unquoted(e)));
            }
        }
        return new Page(contents, new ArrayList<>(commonPrefixes));
    }

    private void deleteObjects(ChannelHandlerContext ctx, FullHttpRequest request, String bucket,
                               String requestId, S3Authenticator.S3Auth auth) {
        requireBucket(bucket); // per-key deletes are idempotent, so they would never report it
        S3RequestXml.DeleteRequest req = S3RequestXml.parseDelete(bodyBytes(request, auth));
        List<String> deleted = new ArrayList<>();
        List<String[]> errors = new ArrayList<>();
        for (S3RequestXml.DeleteObject object : req.objects()) {
            String key = object.key();
            try {
                // A per-object <ETag> is that object's If-Match, evaluated by its owner.
                deleteObjectIdempotent(bucket, key, S3Preconditions.ifMatch(object.etag()));
                deleted.add(key);
            } catch (RuntimeException e) {
                S3Exception mapped = ErrorMapper.toS3(e);
                errors.add(new String[]{key, mapped.error().code(), mapped.getMessage()});
            }
        }
        // In quiet mode S3 omits successfully-deleted keys from the response (errors are still listed).
        List<String> reported = req.quiet() ? List.of() : deleted;
        sendXml(ctx, request, HttpResponseStatus.OK, S3Xml.deleteResult(reported, errors), requestId);
    }

    // ---- request parsing helpers -----------------------------------------------------------

    /** The verified raw object bytes: unframes aws-chunked bodies and enforces the request's
     * payload-integrity mode (literal sha256, chunk-signature chain, checksum trailers) and any
     * {@code Content-MD5}. Checksum headers describe the object rather than every body (on
     * CompleteMultipartUpload they name the whole object), so uploads check them separately. */
    private byte[] bodyBytes(FullHttpRequest request, S3Authenticator.S3Auth auth) {
        return verifiedPayload(request, auth).payload();
    }

    /** {@link #bodyBytes}, plus the already-verified {@code aws-chunked} trailers. */
    private S3Authenticator.VerifiedPayload verifiedPayload(FullHttpRequest request,
                                                            S3Authenticator.S3Auth auth) {
        return verifiedUpload(request, auth).payload();
    }

    /** A verified body and its MD5 (computed once: for {@code Content-MD5} and the PUT ETag). */
    private record VerifiedUpload(S3Authenticator.VerifiedPayload payload, byte[] md5) {
    }

    /** {@link #verifiedPayload}, plus the body's MD5, reusing the {@code Content-MD5} check's digest. */
    private VerifiedUpload verifiedUpload(FullHttpRequest request, S3Authenticator.S3Auth auth) {
        byte[] raw = new byte[request.content().readableBytes()];
        request.content().getBytes(request.content().readerIndex(), raw);
        String encoding = request.headers().get(HttpHeaderNames.CONTENT_ENCODING);
        S3Authenticator.VerifiedPayload body = authenticator.verifiedPayload(auth, raw, encoding);
        byte[] md5 = S3Checksums.verifyContentMd5Digest(request.headers(), body.payload());
        return new VerifiedUpload(body, md5);
    }

    /**
     * The standard object headers a write stores ({@link ObjectHeaders#STANDARD}), blank values
     * skipped. {@code aws-chunked} is the request body's transfer framing, not the object's
     * encoding, so it is dropped from {@code Content-Encoding} (as S3 does), and nothing is stored
     * when it was the only coding.
     */
    static ObjectHeaders objectHeaders(FullHttpRequest request) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String name : ObjectHeaders.STANDARD) {
            String value = request.headers().get(name);
            if (value != null && ObjectHeaders.CONTENT_ENCODING.equals(name)) {
                value = java.util.Arrays.stream(value.split(","))
                        .map(String::trim)
                        .filter(coding -> !coding.isEmpty()
                                && !coding.equalsIgnoreCase("aws-chunked"))
                        .collect(java.util.stream.Collectors.joining(", "));
            }
            if (value != null && !value.isBlank()) {
                values.put(name, value);
            }
        }
        ObjectHeaders headers = new ObjectHeaders(values);
        if (headers.byteSize() > ObjectHeaders.MAX_BYTES) {
            throw new S3Exception(S3ErrorCode.METADATA_TOO_LARGE, "The standard object headers"
                    + " exceed " + ObjectHeaders.MAX_BYTES + " bytes");
        }
        return headers;
    }

    private static Map<String, String> userMetadata(FullHttpRequest request) {
        Map<String, String> meta = new LinkedHashMap<>();
        for (Map.Entry<String, String> h : request.headers()) {
            String name = h.getKey().toLowerCase(Locale.ROOT);
            if (name.startsWith(META_PREFIX) && name.length() > META_PREFIX.length()) {
                meta.put(name.substring(META_PREFIX.length()), h.getValue());
            }
        }
        return meta;
    }

    private static void requireKey(PathParts parts) {
        if (parts.key() == null || parts.key().isEmpty()) {
            throw new S3Exception(S3ErrorCode.METHOD_NOT_ALLOWED, "Missing object key");
        }
    }

    private static int clampMaxKeys(String raw) {
        if (raw == null) {
            return DEFAULT_MAX_KEYS;
        }
        try {
            int v = Integer.parseInt(raw.trim());
            return Math.max(1, Math.min(DEFAULT_MAX_KEYS, v));
        } catch (NumberFormatException e) {
            return DEFAULT_MAX_KEYS;
        }
    }

    private static String first(Map<String, List<String>> q, String key, String dflt) {
        List<String> vs = q.get(key);
        return (vs == null || vs.isEmpty()) ? dflt : vs.get(0);
    }

    private static String encodeToken(String startAfter) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(startAfter.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeToken(String token) {
        try {
            return new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Invalid continuation-token");
        }
    }

    private static long parseLong(String s, long dflt) {
        if (s == null) {
            return dflt;
        }
        try {
            return Long.parseLong(s.trim());
        } catch (NumberFormatException e) {
            return dflt;
        }
    }

    private static String stripLeadingSlash(String s) {
        return s.startsWith("/") ? s.substring(1) : s;
    }

    // ---- response writing ------------------------------------------------------------------

    private void sendXml(ChannelHandlerContext ctx, FullHttpRequest request, HttpResponseStatus status,
                         String xml, String requestId) {
        FullHttpResponse r = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status,
                Unpooled.copiedBuffer(xml, StandardCharsets.UTF_8));
        r.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/xml");
        send(ctx, request, r, requestId);
    }

    private void sendError(ChannelHandlerContext ctx, FullHttpRequest request, S3ErrorCode error,
                           String message, String resource, String requestId) {
        sendError(ctx, request, error, message, resource, requestId, null);
    }

    private void sendError(ChannelHandlerContext ctx, FullHttpRequest request, S3ErrorCode error,
                           String message, String resource, String requestId, String condition) {
        String msg = message == null ? error.defaultMessage() : message;
        FullHttpResponse r = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                HttpResponseStatus.valueOf(error.httpStatus()),
                Unpooled.copiedBuffer(S3Xml.error(error, msg, resource, requestId, condition),
                        StandardCharsets.UTF_8));
        r.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/xml");
        if (error.retryable()) {
            r.headers().set(HttpHeaderNames.RETRY_AFTER, "1");
        }
        send(ctx, request, r, requestId, isHead(request));
    }

    private FullHttpResponse empty(HttpResponseStatus status) {
        return new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.EMPTY_BUFFER);
    }

    private void send(ChannelHandlerContext ctx, FullHttpRequest request, FullHttpResponse response,
                      String requestId) {
        send(ctx, request, response, requestId, isHead(request));
    }

    /**
     * Writes the response, honoring keep-alive. When {@code headOnly} is true the body buffer is
     * cleared but the (already-set) {@code Content-Length} is preserved, as HTTP requires for HEAD.
     */
    private void send(ChannelHandlerContext ctx, FullHttpRequest request, FullHttpResponse response,
                      String requestId, boolean headOnly) {
        response.headers().set("x-amz-request-id", requestId);
        response.headers().set(HttpHeaderNames.SERVER, "Candybox");
        // A streamed upload answered before its body was read (an error) closes the connection
        // once the client has sent the rest, which is discarded unread.
        S3StreamingBody unread = uploadBody != null && !uploadBody.isComplete() ? uploadBody : null;
        boolean keepAlive = HttpUtil.isKeepAlive(request) && unread == null;
        if (response.status().equals(HttpResponseStatus.NOT_MODIFIED)) {
            // A 304 has no body and must not declare a length other than the 200's (RFC 9110 §8.6).
            response.content().clear();
            response.headers().remove(HttpHeaderNames.CONTENT_LENGTH);
        } else if (headOnly) {
            String declared = response.headers().get(HttpHeaderNames.CONTENT_LENGTH, "0");
            response.content().clear();
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, declared);
        } else {
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
        }
        if (keepAlive) {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
            ctx.writeAndFlush(response);
        } else if (unread != null) {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
            markClosing(ctx);
            boolean noBodyComing = unread.awaitingContinue();
            unread.discard();
            if (noBodyComing) {
                // The client still waits for 100 Continue: it sends no body, so close now.
                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
            } else {
                // Let a client still sending read the error, but drain at most DRAIN_LIMIT.
                ctx.writeAndFlush(response).addListener(
                        f -> unread.received().whenComplete((v, t) -> ctx.channel().close()));
            }
        } else {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        }
    }

    private static boolean isHead(FullHttpRequest request) {
        return "HEAD".equalsIgnoreCase(request.method().name());
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOG.warn("Channel exception", cause);
        ctx.close();
    }

    private static String httpDate(long epochMillis) {
        return java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME
                .format(java.time.ZonedDateTime.ofInstant(java.time.Instant.ofEpochMilli(epochMillis),
                        java.time.ZoneOffset.UTC));
    }

    /**
     * Parses an {@code x-amz-copy-source} header ({@code [/]bucket/key[?versionId=...]}), which S3
     * clients URL-encode exactly once. The optional {@code ?} suffix and the bucket/key split are
     * found on the raw value (a {@code ?} or {@code /} that belongs to the key arrives as
     * {@code %3F}/{@code %2F}), then bucket and key are each percent-decoded once, with {@code '+'}
     * kept literal. {@code versionId=null} names the live object (objects are unversioned); any other
     * {@code versionId} is {@link S3ErrorCode#NOT_IMPLEMENTED} (no versioning).
     */
    static PathParts parseCopySource(String header) {
        String raw = stripLeadingSlash(header.strip());
        int query = raw.indexOf('?');
        if (query >= 0) {
            String suffix = raw.substring(query + 1);
            if (suffix.equals("versionId=null")) {
                // The live object is the "null" version, as for versionId=null on GET/HEAD/DELETE.
                return parseCopySource(raw.substring(0, query));
            }
            if (suffix.startsWith("versionId=")) {
                throw new S3Exception(S3ErrorCode.NOT_IMPLEMENTED,
                        "x-amz-copy-source versionId is not supported (no object versioning)");
            }
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Malformed x-amz-copy-source");
        }
        int slash = raw.indexOf('/');
        if (slash <= 0 || slash == raw.length() - 1) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, "Malformed x-amz-copy-source");
        }
        return new PathParts(percentDecode(raw.substring(0, slash)),
                percentDecode(raw.substring(slash + 1)));
    }

    /** Path-style split of a decoded request path into bucket + key (both may be null/empty). */
    record PathParts(String bucket, String key) {
        static PathParts parse(String rawPath) {
            String p = stripLeading(rawPath);
            if (p.isEmpty()) {
                return new PathParts(null, null);
            }
            int slash = p.indexOf('/');
            if (slash < 0) {
                return new PathParts(percentDecode(p), null);
            }
            String bucket = percentDecode(p.substring(0, slash));
            String key = percentDecode(p.substring(slash + 1));
            return new PathParts(bucket, key);
        }

        private static String stripLeading(String s) {
            return s.startsWith("/") ? s.substring(1) : s;
        }
    }

    /**
     * Percent-decodes a path component (UTF-8) WITHOUT treating {@code '+'} as a space — in an S3 key a
     * literal {@code '+'} must survive. Slashes already in the string are preserved.
     */
    static String percentDecode(String s) {
        if (s.indexOf('%') < 0) {
            return s;
        }
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '%' && i + 2 < s.length()) {
                int hi = Character.digit(s.charAt(i + 1), 16);
                int lo = Character.digit(s.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.write((hi << 4) + lo);
                    i += 2;
                    continue;
                }
            }
            // Multi-byte chars are emitted as UTF-8 bytes.
            byte[] bytes = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
            out.write(bytes, 0, bytes.length);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
}
