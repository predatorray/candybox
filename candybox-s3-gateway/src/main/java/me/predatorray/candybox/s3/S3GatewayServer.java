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

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import java.net.InetSocketAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Netty bootstrap for the S3 gateway: a boss/worker event-loop pair handling HTTP framing, and a
 * dedicated blocking {@link EventExecutorGroup} on which {@link S3Handler} runs so the synchronous
 * Candybox client calls never block an I/O thread.
 *
 * <p>Requests are aggregated into a {@code FullHttpRequest} bounded by one node frame, except a
 * PutObject / UploadPart body larger than that, which {@link S3UploadStreamer} streams (with bounded
 * buffering) to the handler and on to the key's owner in frame-sized appends (#248).
 */
final class S3GatewayServer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(S3GatewayServer.class);
    /** The nodes' default {@code streamed.uploads.idle.timeout.millis} (the node config is not
     * visible here, so the gateway can only compare against the default). */
    static final long NODE_STREAM_IDLE_TIMEOUT_MILLIS = 300_000L;

    private final S3GatewayConfig config;
    private final CandyStore store;
    private final S3Authenticator authenticator;
    private final S3AccessControl access;
    private final S3Sts sts;
    private final java.util.function.LongSupplier credentialLoadErrors;

    private EventLoopGroup boss;
    private EventLoopGroup workers;
    private EventExecutorGroup blockingGroup;
    private S3StreamedUploads streamedUploads;
    private Channel channel;

    S3GatewayServer(S3GatewayConfig config, CandyStore store) {
        this.config = config;
        this.store = store;
        boolean authEnabled = config.s3AuthEnabled();
        me.predatorray.candybox.common.auth.S3KeyStore keys;
        java.util.function.LongSupplier credentialErrors = () -> 0L;
        if (authEnabled) {
            if (config.security().credentialsFile() == null) {
                throw new IllegalArgumentException(
                        "s3.auth.enabled=true requires auth.credentials.file (the s3.key.* entries)");
            }
            me.predatorray.candybox.common.auth.FileCredentialStore file =
                    new me.predatorray.candybox.common.auth.FileCredentialStore(
                            config.security().credentialsFile());
            keys = file;
            credentialErrors = file::loadErrors;
        } else {
            keys = accessKeyId -> java.util.Optional.empty();
        }
        me.predatorray.candybox.common.Clock clock = me.predatorray.candybox.common.SystemClock.INSTANCE;
        S3SessionTokens sessions = null;
        if (config.s3StsEnabled()) {
            if (!authEnabled) {
                throw new IllegalArgumentException("s3.sts.enabled=true requires s3.auth.enabled=true");
            }
            sessions = new S3SessionTokens(keys::sessionTokenKeys);
            if (!sessions.canIssue()) {
                throw new IllegalArgumentException("s3.sts.enabled=true requires an active session-token"
                        + " key (s3.sts.key.<id> / s3.sts.active-key in the credentials file)");
            }
        }
        this.credentialLoadErrors = credentialErrors;
        this.authenticator = new S3Authenticator(authEnabled, config.s3AllowAnonymous(), keys,
                config.region(), config.s3AuthAnyRegion(), clock, sessions);
        this.access = new S3AccessControl(authEnabled, store);
        this.sts = sessions == null ? null
                : new S3Sts(authenticator, sessions, clock, config.s3StsMaxDurationSeconds());
    }

    void start() {
        long maxBody = config.maxRequestBodyBytes();
        // Headroom over the decoded body for aws-chunked framing (>= 1.1% at the 8 KiB minimum
        // chunk) and small XML bodies.
        int maxContent = (int) Math.min(maxBody + maxBody / 64 + (64 << 10), Integer.MAX_VALUE - 8L);
        boss = new NioEventLoopGroup(1);
        workers = new NioEventLoopGroup();
        blockingGroup = new DefaultEventExecutorGroup(config.workerThreads());
        // Streamed upload bodies are read on threads of their own, never on blockingGroup (#276).
        S3StreamedUploads uploads = new S3StreamedUploads(config.maxStreamedUploads());
        if (config.streamedUploadIdleTimeoutMillis() >= NODE_STREAM_IDLE_TIMEOUT_MILLIS) {
            LOG.warn("s3.streamed-uploads.idle-timeout-ms ({}) is not below the nodes' default"
                    + " streamed.uploads.idle.timeout.millis ({}): a node may abort a stream the"
                    + " gateway still waits on; keep the nodes' timeout above the gateway's",
                    config.streamedUploadIdleTimeoutMillis(), NODE_STREAM_IDLE_TIMEOUT_MILLIS);
        }
        streamedUploads = uploads;
        javax.net.ssl.SSLContext sslContext = config.security().serverSslContext();

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(boss, workers)
                .channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (sslContext != null) {
                            javax.net.ssl.SSLEngine engine = sslContext.createSSLEngine();
                            engine.setUseClientMode(false);
                            ch.pipeline().addLast(new io.netty.handler.ssl.SslHandler(engine));
                        }
                        ch.pipeline().addLast(new HttpServerCodec());
                        ch.pipeline().addLast(new S3UploadStreamer(maxBody,
                                config.maxUploadBodyBytes(), config.streamedUploadIdleTimeoutMillis()));
                        ch.pipeline().addLast(new S3BodyLimitHandler(maxBody,
                                config.maxUploadBodyBytes()));
                        ch.pipeline().addLast(new HttpObjectAggregator(maxContent));
                        // Run the (blocking) handler off the I/O event loop.
                        ch.pipeline().addLast(blockingGroup,
                                new S3Handler(store, config, authenticator, access, sts, uploads));
                    }
                });

        channel = bootstrap.bind(new InetSocketAddress(config.bindHost(), config.bindPort()))
                .syncUninterruptibly().channel();
        LOG.info("S3 gateway listening on {}:{}", config.bindHost(), port());
    }

    /** Failed credentials-file reloads and rejected {@code s3.sts.*} sections (a metric). */
    long credentialLoadErrors() {
        return credentialLoadErrors.getAsLong();
    }

    /** Prometheus exposition of the streamed-upload gauges and counters (empty before start). */
    String streamedUploadMetrics() {
        S3StreamedUploads uploads = streamedUploads;
        return uploads == null ? "" : uploads.metrics();
    }

    /** The streamed-upload pool, or null before {@link #start()}. */
    S3StreamedUploads streamedUploads() {
        return streamedUploads;
    }

    int port() {
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
        if (channel != null) {
            channel.close().syncUninterruptibly();
        }
        // Drain streamed uploads (bounded) while the event loops still carry their bytes.
        if (streamedUploads != null) {
            streamedUploads.close();
        }
        if (boss != null) {
            boss.shutdownGracefully();
        }
        if (workers != null) {
            workers.shutdownGracefully();
        }
        if (blockingGroup != null) {
            blockingGroup.shutdownGracefully();
        }
    }
}
