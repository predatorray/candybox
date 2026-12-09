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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.EmptyHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Sits ahead of {@link S3BodyLimitHandler} and the {@code HttpObjectAggregator} and streams the
 * body of a large PutObject / UploadPart instead of aggregating it (#248). A request whose body is
 * declared larger than {@code inlineLimit} (one node frame) and at most {@code uploadLimit} goes
 * downstream at once as a {@link Streamed}: its headers, plus an {@link S3StreamingBody} that the
 * rest of the body is fed into as it arrives, with bounded buffering. An upload whose length is not
 * declared is buffered up to {@code inlineLimit} first: if it ends within that it goes on as an
 * ordinary aggregated request, else it is streamed from there. Every other request, and an upload
 * declared larger than {@code uploadLimit} (which {@link S3BodyLimitHandler} refuses), passes
 * through untouched.
 *
 * <p>For a streamed request it defers {@code 100 Continue} to the first read of the body (see
 * {@link S3StreamingBody}), so a request refused on its headers never invites the body. An
 * undeclared-length upload, which must be read to be classified, is answered at once, as the
 * aggregator does.
 */
final class S3UploadStreamer extends ChannelInboundHandlerAdapter {

    /** A streamed upload: its headers (with an empty body) and the body stream. */
    record Streamed(FullHttpRequest request, S3StreamingBody body) {
    }

    private final long inlineLimit;
    private final long uploadLimit;
    private final long idleTimeoutMillis;

    /** The body being streamed, until its last content. */
    private S3StreamingBody current;
    /** An upload of undeclared length still deciding (buffered up to inlineLimit). */
    private HttpRequest pending;
    private CompositeByteBuf pendingBody;

    S3UploadStreamer(long inlineLimit, long uploadLimit, long idleTimeoutMillis) {
        this.inlineLimit = inlineLimit;
        this.uploadLimit = uploadLimit;
        this.idleTimeoutMillis = idleTimeoutMillis;
    }

    /**
     * Whether {@code request} is a PutObject or UploadPart carrying its own body (not a copy): the
     * requests whose body may exceed one frame. Routed exactly as {@link S3Handler} routes them.
     */
    static boolean isObjectUpload(HttpRequest request) {
        if (!"PUT".equals(request.method().name())) {
            return false;
        }
        String copySource = request.headers().get("x-amz-copy-source");
        if (copySource != null && !copySource.isBlank()) {
            return false;
        }
        try {
            S3Handler.checkRequestTarget(request.uri());
            QueryStringDecoder decoder = S3Handler.requestTarget(request.uri());
            S3Handler.PathParts parts = S3Handler.PathParts.parse(decoder.rawPath());
            if (parts.key() == null || parts.key().isEmpty()) {
                return false;
            }
            Set<String> names = decoder.parameters().keySet().stream()
                    .map(name -> name.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
            S3Router.S3Action action = S3Router.route("PUT", parts.bucket(), parts.key(), names);
            return action == S3Router.S3Action.PUT_OBJECT
                    || action == S3Router.S3Action.UPLOAD_PART;
        } catch (RuntimeException malformed) {
            return false; // the handler answers the malformed request
        }
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof HttpRequest request && !(msg instanceof FullHttpRequest)) {
            if (current == null && pending == null && request.decoderResult().isSuccess()
                    && isObjectUpload(request)) {
                long declared = S3BodyLimitHandler.declaredLength(request);
                if (declared > inlineLimit && declared <= uploadLimit) {
                    startStreaming(ctx, request, null);
                    return;
                }
                if (declared < 0) {
                    continueIfExpected(ctx, request);
                    pending = request;
                    pendingBody = ctx.alloc().compositeBuffer(Integer.MAX_VALUE);
                    return;
                }
            }
        } else if (msg instanceof HttpContent content) {
            // A decoding failure (a malformed chunk, say) ends the body: the decoder reads
            // nothing more from this connection.
            boolean malformed = content.decoderResult().isFailure();
            boolean last = msg instanceof LastHttpContent || malformed;
            if (current != null) {
                S3StreamingBody body = current;
                if (last) {
                    current = null;
                }
                if (malformed) {
                    content.release();
                    body.malformed(content.decoderResult().cause());
                } else {
                    body.offer(content.content(), last);
                }
                return;
            }
            if (pending != null) {
                pendingBody.addComponent(true, content.content());
                if (last) {
                    FullHttpRequest full = new DefaultFullHttpRequest(pending.protocolVersion(),
                            pending.method(), pending.uri(), pendingBody, headersOf(pending),
                            EmptyHttpHeaders.INSTANCE);
                    HttpUtil.setTransferEncodingChunked(full, false);
                    HttpUtil.setContentLength(full, pendingBody.readableBytes());
                    if (malformed) {
                        full.setDecoderResult(content.decoderResult());
                    }
                    pending = null;
                    pendingBody = null;
                    ctx.fireChannelRead(full);
                } else if (pendingBody.readableBytes() > inlineLimit) {
                    HttpRequest request = pending;
                    ByteBuf buffered = pendingBody;
                    pending = null;
                    pendingBody = null;
                    startStreaming(ctx, request, buffered);
                }
                return;
            }
        }
        ctx.fireChannelRead(msg);
    }

    private void startStreaming(ChannelHandlerContext ctx, HttpRequest request, ByteBuf buffered) {
        // An undeclared-length upload (buffered != null) was already sent 100 Continue.
        S3StreamingBody body = new S3StreamingBody(ctx.channel(), idleTimeoutMillis,
                buffered == null && HttpUtil.is100ContinueExpected(request));
        current = body;
        FullHttpRequest headers = new DefaultFullHttpRequest(request.protocolVersion(),
                request.method(), request.uri(), Unpooled.EMPTY_BUFFER, headersOf(request),
                EmptyHttpHeaders.INSTANCE);
        if (buffered != null) {
            body.offer(buffered, false);
        }
        ctx.fireChannelRead(new Streamed(headers, body));
    }

    private static HttpHeaders headersOf(HttpRequest request) {
        HttpHeaders headers = request.headers().copy();
        headers.remove(HttpHeaderNames.EXPECT);
        return headers;
    }

    /** Sends {@code 100 Continue} to a client waiting for it, as the aggregator would. */
    private static void continueIfExpected(ChannelHandlerContext ctx, HttpRequest request) {
        if (HttpUtil.is100ContinueExpected(request)) {
            ctx.writeAndFlush(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                    HttpResponseStatus.CONTINUE, Unpooled.EMPTY_BUFFER));
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        cleanUp();
        super.channelInactive(ctx);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        cleanUp();
    }

    private void cleanUp() {
        if (current != null) {
            current.connectionClosed();
            current = null;
        }
        if (pendingBody != null) {
            pendingBody.release();
            pendingBody = null;
            pending = null;
        }
    }
}
