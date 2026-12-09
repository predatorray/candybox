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
import io.netty.channel.Channel;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A request body that streams from the connection to a blocking reader (#248), with bounded
 * buffering: the event loop {@link #offer}s each received buffer, and once more than
 * {@link #HIGH_WATERMARK} bytes wait unread the channel stops reading from the socket (TCP flow
 * control then holds the client back) until the reader drains them below {@link #LOW_WATERMARK}.
 * So a connection holds at most about {@code HIGH_WATERMARK} plus one socket read of body bytes,
 * however large the body.
 *
 * <p>A reader that waits {@code idleTimeoutMillis} with nothing to read fails with
 * {@code RequestTimeout}; a connection that closes mid-body fails it with {@code IncompleteBody}.
 * {@link #discard} drops whatever is buffered or still to come, for a request answered before its
 * body was read; once more than {@link #DRAIN_LIMIT} bytes have been dropped, {@link #received}
 * completes anyway so the connection can be closed rather than drained for gigabytes.
 *
 * <p>For a client waiting on {@code Expect: 100-continue}, {@code 100 Continue} is sent only when
 * the body is first read, that is after the request was authenticated, authorized and accepted by
 * the node; a request refused before then gets its final response instead, and no body is sent.
 */
final class S3StreamingBody extends InputStream {

    static final int HIGH_WATERMARK = 1 << 20;
    static final int LOW_WATERMARK = 256 << 10;
    /** At most this much of a refused body is read and dropped before the connection closes. */
    static final long DRAIN_LIMIT = 4L << 20;

    private final Channel channel;
    private final long idleTimeoutMillis;
    private final ArrayDeque<ByteBuf> buffers = new ArrayDeque<>();
    private final CompletableFuture<Void> received = new CompletableFuture<>();
    private long buffered;
    private boolean ended;
    private boolean failed;
    /** Why the body failed (when {@link #failed}). */
    private S3Exception failure;
    private boolean discarding;
    private boolean paused;
    private long drained;
    /** The client waits for {@code 100 Continue}, which has not been sent yet. */
    private boolean awaitingContinue;

    S3StreamingBody(Channel channel, long idleTimeoutMillis) {
        this(channel, idleTimeoutMillis, false);
    }

    /** @param expectContinue the client waits for {@code 100 Continue} before sending the body */
    S3StreamingBody(Channel channel, long idleTimeoutMillis, boolean expectContinue) {
        this.channel = channel;
        this.idleTimeoutMillis = idleTimeoutMillis;
        this.awaitingContinue = expectContinue;
    }

    /** Whether the client is still waiting for {@code 100 Continue} (so it sent no body yet). */
    synchronized boolean awaitingContinue() {
        return awaitingContinue;
    }

    /** Sends {@code 100 Continue} if the client waits for it; called on the first read. */
    private void proceed() {
        boolean send;
        synchronized (this) {
            send = awaitingContinue && !discarding;
            awaitingContinue = false;
        }
        if (send) {
            channel.writeAndFlush(new io.netty.handler.codec.http.DefaultFullHttpResponse(
                    io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                    io.netty.handler.codec.http.HttpResponseStatus.CONTINUE,
                    io.netty.buffer.Unpooled.EMPTY_BUFFER));
        }
    }

    /** Completes when the client has sent the whole body (or the connection closed). */
    CompletableFuture<Void> received() {
        return received;
    }

    /** Event loop: the next body bytes ({@code buf} is taken over); {@code last} ends the body. */
    void offer(ByteBuf buf, boolean last) {
        boolean pause = false;
        boolean drainedEnough = false;
        synchronized (this) {
            if (discarding || ended) {
                drained += buf.readableBytes();
                drainedEnough = discarding && drained > DRAIN_LIMIT;
                buf.release();
            } else if (buf.isReadable()) {
                buffers.add(buf);
                buffered += buf.readableBytes();
            } else {
                buf.release();
            }
            if (last) {
                // Hold reading until the handler is done with this upload, so requests
                // pipelined behind it wait in the socket rather than in the gateway (#276).
                // Turned off before the end is visible to the reader: the handler turns reading
                // back on from another thread once it answered, and must not be overtaken.
                if (!discarding) {
                    channel.config().setAutoRead(false);
                }
                ended = true;
                paused = false;
            } else if (!discarding && buffered > HIGH_WATERMARK && !paused) {
                paused = true;
                pause = true;
            }
            notifyAll();
        }
        if (pause) {
            channel.config().setAutoRead(false);
        }
        if (last || drainedEnough) {
            received.complete(null);
        }
    }

    /** Event loop: the connection closed before the body ended. */
    void connectionClosed() {
        fail(new S3Exception(S3ErrorCode.INCOMPLETE_BODY,
                "The connection closed before the request body ended"));
    }

    /**
     * Event loop: the HTTP decoder found the body malformed (a bad chunk size, say). It reads
     * nothing more from the connection, so the body ends here, failed.
     */
    void malformed() {
        fail(new S3Exception(S3ErrorCode.INVALID_REQUEST, "Malformed request body"));
    }

    private void fail(S3Exception why) {
        synchronized (this) {
            if (!ended) {
                failed = true;
                failure = why;
                ended = true;
            }
            releaseBuffers();
            notifyAll();
        }
        received.complete(null);
    }

    /** Drops the rest of the body: what is buffered now and whatever still arrives. */
    void discard() {
        boolean resume;
        synchronized (this) {
            discarding = true;
            releaseBuffers();
            resume = paused;
            paused = false;
            notifyAll();
        }
        if (resume) {
            resumeReading();
        }
    }

    /** Whether the client sent the whole body and all of it was read. */
    synchronized boolean isComplete() {
        return ended && !failed && buffers.isEmpty() && !discarding;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        proceed();
        boolean resume = false;
        int n;
        synchronized (this) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(idleTimeoutMillis);
            while (buffers.isEmpty() && !ended && !discarding) {
                long waitNanos = deadline - System.nanoTime();
                if (waitNanos <= 0) {
                    throw new S3Exception(S3ErrorCode.REQUEST_TIMEOUT,
                            S3ErrorCode.REQUEST_TIMEOUT.defaultMessage());
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, waitNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("Interrupted reading the request body");
                }
            }
            if (failed) {
                throw new S3Exception(failure.error(), failure.getMessage());
            }
            if (buffers.isEmpty()) {
                return -1; // ended, or discarded
            }
            ByteBuf head = buffers.peek();
            n = Math.min(len, head.readableBytes());
            head.readBytes(b, off, n);
            if (!head.isReadable()) {
                buffers.poll().release();
            }
            buffered -= n;
            if (paused && buffered < LOW_WATERMARK) {
                paused = false;
                resume = true;
            }
        }
        if (resume) {
            resumeReading();
        }
        return n;
    }

    private void resumeReading() {
        channel.eventLoop().execute(() -> {
            synchronized (this) {
                if (ended && !discarding) {
                    return; // the handler resumes reading once it answered this upload
                }
            }
            channel.config().setAutoRead(true);
            channel.read();
        });
    }

    private void releaseBuffers() {
        ByteBuf buf;
        while ((buf = buffers.poll()) != null) {
            buf.release();
        }
        buffered = 0;
    }
}
