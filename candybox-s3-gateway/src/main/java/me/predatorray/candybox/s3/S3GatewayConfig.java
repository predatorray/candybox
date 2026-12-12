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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import me.predatorray.candybox.common.config.SecurityConfig;
import me.predatorray.candybox.protocol.FrameCodec;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.transport.TcpTransport;

/**
 * Deployment-facing configuration for the S3 gateway process, loaded from a {@code .properties} file
 * with environment-variable overrides — the same 12-factor convention as the storage node's
 * {@code ServerConfig}: each key maps to {@code CANDYBOX_<KEY>} (dots to underscores, upper-cased) and
 * the environment wins. See {@code S3_GATEWAY_PLAN.md} §11.
 */
public final class S3GatewayConfig {

    /** Default S3 HTTP listen port (plain HTTP; TLS is terminated at the load balancer). */
    public static final int DEFAULT_PORT = 9711;
    /** Default HTTP health/metrics port. */
    public static final int DEFAULT_HEALTH_PORT = 9712;
    /** Default single-PUT / part ceiling: 5 GiB, further capped by what fits in one node frame. */
    public static final long DEFAULT_MAX_OBJECT_BYTES = 5L * 1024 * 1024 * 1024;

    /** Default cap on STS session lifetime: 12 hours, AWS's AssumeRole maximum. */
    public static final int DEFAULT_STS_MAX_DURATION_SECONDS = 43_200;

    /** Default cap on concurrent streamed uploads per gateway (#276). */
    public static final int DEFAULT_MAX_STREAMED_UPLOADS = 64;
    /** Default time a streamed upload body may send nothing before it fails with RequestTimeout. */
    public static final long DEFAULT_STREAMED_UPLOAD_IDLE_TIMEOUT_MILLIS = 120_000L;

    private static final String ENV_PREFIX = "CANDYBOX_";

    private final String bindHost;
    private final int bindPort;
    private final int healthPort;
    private final String zookeeperConnect;
    private final String region;
    private final long maxObjectBytes;
    private final int maxFrameSizeBytes;
    private final int workerThreads;
    private final int maxStreamedUploads;
    private final long streamedUploadIdleTimeoutMillis;
    private final long routerCacheTtlMillis;
    private final int clientConnectionsPerNode;
    private final int clientMaxConcurrentRequests;
    private final long clientAcquireTimeoutMillis;
    private final long clientRequestTimeoutMillis;
    private final long routerUnownedRetryMillis;
    private final int nodeConnectTimeoutMillis;
    private final int nodeReadTimeoutMillis;
    private final SecurityConfig security;
    private final boolean s3AuthEnabled;
    private final boolean s3AllowAnonymous;
    private final boolean s3StsEnabled;
    private final int s3StsMaxDurationSeconds;
    private final boolean s3AuthAnyRegion;

    private S3GatewayConfig(Builder b) {
        this.bindHost = b.bindHost;
        this.bindPort = b.bindPort;
        this.healthPort = b.healthPort;
        this.zookeeperConnect = b.zookeeperConnect;
        this.region = b.region;
        this.maxObjectBytes = b.maxObjectBytes;
        this.maxFrameSizeBytes = b.maxFrameSizeBytes;
        this.workerThreads = b.workerThreads;
        this.maxStreamedUploads = b.maxStreamedUploads;
        this.streamedUploadIdleTimeoutMillis = b.streamedUploadIdleTimeoutMillis;
        this.routerCacheTtlMillis = b.routerCacheTtlMillis;
        this.clientConnectionsPerNode = b.clientConnectionsPerNode;
        this.clientMaxConcurrentRequests = b.clientMaxConcurrentRequests;
        this.clientAcquireTimeoutMillis = b.clientAcquireTimeoutMillis;
        this.clientRequestTimeoutMillis = b.clientRequestTimeoutMillis;
        this.routerUnownedRetryMillis = b.routerUnownedRetryMillis;
        this.nodeConnectTimeoutMillis = b.nodeConnectTimeoutMillis;
        this.nodeReadTimeoutMillis = b.nodeReadTimeoutMillis;
        this.security = b.security;
        this.s3AuthEnabled = b.s3AuthEnabled;
        this.s3AllowAnonymous = b.s3AllowAnonymous;
        this.s3StsEnabled = b.s3StsEnabled;
        this.s3StsMaxDurationSeconds = b.s3StsMaxDurationSeconds;
        this.s3AuthAnyRegion = b.s3AuthAnyRegion;
    }

    public static S3GatewayConfig load(Path propertiesFile) {
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(propertiesFile)) {
            props.load(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read config file: " + propertiesFile, e);
        }
        return fromProperties(props, System.getenv());
    }

    public static S3GatewayConfig fromProperties(Properties props, Map<String, String> env) {
        Resolver r = new Resolver(props, env);
        HostPort bind = HostPort.parse(r.get("s3.bind").orElse("0.0.0.0:" + DEFAULT_PORT), DEFAULT_PORT);
        return new Builder()
                .bindHost(bind.host)
                .bindPort(bind.port)
                .healthPort(r.getInt("health.port").orElse(DEFAULT_HEALTH_PORT))
                .zookeeperConnect(r.require("zookeeper.connect"))
                .region(r.get("s3.region").orElse("us-east-1"))
                .maxObjectBytes(r.getLong("s3.max-object-bytes").orElse(DEFAULT_MAX_OBJECT_BYTES))
                .maxFrameSizeBytes(r.getInt("max.frame.size.bytes")
                        .orElse(FrameCodec.DEFAULT_MAX_FRAME_BYTES))
                .workerThreads(r.getInt("s3.worker-threads")
                        .orElse(Math.max(4, Runtime.getRuntime().availableProcessors() * 2)))
                .maxStreamedUploads(r.getInt("s3.streamed-uploads.max")
                        .orElse(DEFAULT_MAX_STREAMED_UPLOADS))
                .streamedUploadIdleTimeoutMillis(r.getLong("s3.streamed-uploads.idle-timeout-ms")
                        .orElse(DEFAULT_STREAMED_UPLOAD_IDLE_TIMEOUT_MILLIS))
                .routerCacheTtlMillis(r.getLong("s3.router-cache-ttl-ms").orElse(5_000L))
                .clientConnectionsPerNode(r.getInt("client.connections.per.node").orElse(4))
                .clientMaxConcurrentRequests(r.getInt("client.max.concurrent.requests").orElse(64))
                .clientAcquireTimeoutMillis(r.getLong("client.acquire.timeout.millis").orElse(5_000L))
                .clientRequestTimeoutMillis(r.getLong("client.request.timeout.millis").orElse(120_000L))
                .routerUnownedRetryMillis(r.getLong("s3.router-unowned-retry-ms").orElse(15_000L))
                .nodeConnectTimeoutMillis(r.getInt("node.connect.timeout.ms")
                        .orElse(TcpTransport.DEFAULT_CONNECT_TIMEOUT_MILLIS))
                .nodeReadTimeoutMillis(r.getInt("node.read.timeout.ms")
                        .orElse(TcpTransport.DEFAULT_READ_TIMEOUT_MILLIS))
                .security(SecurityConfig.resolve(r::get))
                .s3AuthEnabled(r.get("s3.auth.enabled").map(Boolean::parseBoolean).orElse(false))
                .s3AllowAnonymous(r.get("s3.auth.allow-anonymous").map(Boolean::parseBoolean)
                        .orElse(true))
                .s3StsEnabled(r.get("s3.sts.enabled").map(Boolean::parseBoolean).orElse(false))
                .s3StsMaxDurationSeconds(r.getInt("s3.sts.max-duration-seconds")
                        .orElse(DEFAULT_STS_MAX_DURATION_SECONDS))
                .s3AuthAnyRegion(r.get("s3.auth.any-region").map(Boolean::parseBoolean)
                        .orElse(false))
                .build();
    }

    public String bindHost() {
        return bindHost;
    }

    public int bindPort() {
        return bindPort;
    }

    public int healthPort() {
        return healthPort;
    }

    public String zookeeperConnect() {
        return zookeeperConnect;
    }

    public String region() {
        return region;
    }

    public long maxObjectBytes() {
        return maxObjectBytes;
    }

    /** The node protocol frame cap; must match the nodes' {@code max.frame.size.bytes}. */
    public int maxFrameSizeBytes() {
        return maxFrameSizeBytes;
    }

    /**
     * The largest request body aggregated in memory and sent to a node in one frame:
     * {@code s3.max-object-bytes}, capped by what fits in a single node frame. A larger PUT /
     * UploadPart body is streamed instead (up to {@link #maxUploadBodyBytes()}); any other request
     * body must fit this.
     */
    public long maxRequestBodyBytes() {
        return Math.min(maxObjectBytes, Message.maxInlineDataBytes(maxFrameSizeBytes));
    }

    /**
     * The largest PUT / UploadPart body accepted (#248): {@code s3.max-object-bytes}. Bodies over
     * {@link #maxRequestBodyBytes()} are streamed to the node in frames of
     * {@link #streamChunkBytes()} instead of being aggregated.
     */
    public long maxUploadBodyBytes() {
        return maxObjectBytes;
    }

    /** Object bytes per streamed-upload frame: the client default, capped to fit one frame. */
    public int streamChunkBytes() {
        return Math.min(me.predatorray.candybox.client.CandyboxClient.STREAM_CHUNK_BYTES,
                Message.maxInlineDataBytes(maxFrameSizeBytes));
    }

    public int workerThreads() {
        return workerThreads;
    }

    /**
     * {@code s3.streamed-uploads.max}: the most PUT / UploadPart bodies larger than one frame that
     * this gateway streams at once. Each runs on a thread of its own, outside the
     * {@code s3.worker-threads} pool; one more is refused with {@code 503 SlowDown} (#276).
     */
    public int maxStreamedUploads() {
        return maxStreamedUploads;
    }

    /**
     * {@code s3.streamed-uploads.idle-timeout-ms}: a streamed upload body that sends nothing for
     * this long fails with {@code 400 RequestTimeout}.
     */
    public long streamedUploadIdleTimeoutMillis() {
        return streamedUploadIdleTimeoutMillis;
    }

    public long routerCacheTtlMillis() {
        return routerCacheTtlMillis;
    }

    /** Bound on connecting to a node (TCP connect, each TLS handshake read); 0 = no limit. */
    public int nodeConnectTimeoutMillis() {
        return nodeConnectTimeoutMillis;
    }

    /** Bound on each blocking read while awaiting a node's response; 0 = no limit. */
    public int nodeReadTimeoutMillis() {
        return nodeReadTimeoutMillis;
    }

    public int clientConnectionsPerNode() { return clientConnectionsPerNode; }

    public int clientMaxConcurrentRequests() { return clientMaxConcurrentRequests; }

    public long clientAcquireTimeoutMillis() { return clientAcquireTimeoutMillis; }

    public long clientRequestTimeoutMillis() { return clientRequestTimeoutMillis; }

    public long routerUnownedRetryMillis() {
        return routerUnownedRetryMillis;
    }

    /** The shared {@code auth.*} / {@code tls.*} surface: how this gateway dials the nodes. */
    public SecurityConfig security() {
        return security;
    }

    /** SigV4 verification on; unsigned requests become the anonymous principal (or are blocked). */
    public boolean s3AuthEnabled() {
        return s3AuthEnabled;
    }

    /** The kill switch (AWS "Block Public Access"-style): {@code false} rejects all unsigned
     * requests regardless of ACL grants. */
    public boolean s3AllowAnonymous() {
        return s3AllowAnonymous;
    }

    /** Temporary credentials: the STS endpoint on {@code POST /} and session-token verification. */
    public boolean s3StsEnabled() {
        return s3StsEnabled;
    }

    /** The longest {@code DurationSeconds} an STS call may request (and the session lifetime cap). */
    public int s3StsMaxDurationSeconds() {
        return s3StsMaxDurationSeconds;
    }

    /**
     * {@code true} accepts SigV4 requests whose credential scope names any region, as MinIO and
     * other S3-compatible servers do; {@code false} (the default, like AWS) requires
     * {@link #region()}. Either way the signature is checked with the scope's own region.
     */
    public boolean s3AuthAnyRegion() {
        return s3AuthAnyRegion;
    }

    private record HostPort(String host, int port) {
        static HostPort parse(String value, int defaultPort) {
            int colon = value.lastIndexOf(':');
            if (colon < 0) {
                return new HostPort(value, defaultPort);
            }
            String host = value.substring(0, colon);
            int port = Integer.parseInt(value.substring(colon + 1).trim());
            return new HostPort(host.isEmpty() ? "0.0.0.0" : host, port);
        }
    }

    private static final class Resolver {
        private final Properties props;
        private final Map<String, String> env;

        Resolver(Properties props, Map<String, String> env) {
            this.props = props;
            this.env = env;
        }

        Optional<String> get(String key) {
            String envVal = env.get(ENV_PREFIX + key.toUpperCase().replace('.', '_').replace('-', '_'));
            if (envVal != null && !envVal.isBlank()) {
                return Optional.of(envVal.trim());
            }
            String fileVal = props.getProperty(key);
            return (fileVal != null && !fileVal.isBlank()) ? Optional.of(fileVal.trim()) : Optional.empty();
        }

        String require(String key) {
            return get(key).orElseThrow(() -> new IllegalArgumentException(
                    "Missing required config key '" + key + "' (or env "
                            + ENV_PREFIX + key.toUpperCase().replace('.', '_').replace('-', '_') + ")"));
        }

        Optional<Integer> getInt(String key) {
            return get(key).map(Integer::parseInt);
        }

        Optional<Long> getLong(String key) {
            return get(key).map(Long::parseLong);
        }
    }

    static final class Builder {
        private String bindHost = "0.0.0.0";
        private int bindPort = DEFAULT_PORT;
        private int healthPort = DEFAULT_HEALTH_PORT;
        private String zookeeperConnect;
        private String region = "us-east-1";
        private long maxObjectBytes = DEFAULT_MAX_OBJECT_BYTES;
        private int maxFrameSizeBytes = FrameCodec.DEFAULT_MAX_FRAME_BYTES;
        private SecurityConfig security = SecurityConfig.disabled();
        private boolean s3AuthEnabled = false;
        private boolean s3AllowAnonymous = true;
        private boolean s3StsEnabled = false;
        private int s3StsMaxDurationSeconds = DEFAULT_STS_MAX_DURATION_SECONDS;
        private boolean s3AuthAnyRegion = false;
        private int workerThreads = 8;
        private int maxStreamedUploads = DEFAULT_MAX_STREAMED_UPLOADS;
        private long streamedUploadIdleTimeoutMillis = DEFAULT_STREAMED_UPLOAD_IDLE_TIMEOUT_MILLIS;
        private long routerCacheTtlMillis = 5_000L;
        private int clientConnectionsPerNode = 4;
        private int clientMaxConcurrentRequests = 64;
        private long clientAcquireTimeoutMillis = 5_000;
        private long clientRequestTimeoutMillis = 120_000;
        private long routerUnownedRetryMillis = 15_000L;
        private int nodeConnectTimeoutMillis = TcpTransport.DEFAULT_CONNECT_TIMEOUT_MILLIS;
        private int nodeReadTimeoutMillis = TcpTransport.DEFAULT_READ_TIMEOUT_MILLIS;

        Builder bindHost(String v) {
            this.bindHost = v;
            return this;
        }

        Builder bindPort(int v) {
            this.bindPort = v;
            return this;
        }

        Builder healthPort(int v) {
            this.healthPort = v;
            return this;
        }

        Builder zookeeperConnect(String v) {
            this.zookeeperConnect = v;
            return this;
        }

        Builder region(String v) {
            this.region = v;
            return this;
        }

        Builder maxObjectBytes(long v) {
            this.maxObjectBytes = v;
            return this;
        }

        Builder maxFrameSizeBytes(int v) {
            this.maxFrameSizeBytes = v;
            return this;
        }

        Builder workerThreads(int v) {
            this.workerThreads = v;
            return this;
        }

        Builder maxStreamedUploads(int v) {
            if (v < 1) {
                throw new IllegalArgumentException("s3.streamed-uploads.max must be positive");
            }
            this.maxStreamedUploads = v;
            return this;
        }

        Builder streamedUploadIdleTimeoutMillis(long v) {
            if (v < 1) {
                throw new IllegalArgumentException(
                        "s3.streamed-uploads.idle-timeout-ms must be positive");
            }
            this.streamedUploadIdleTimeoutMillis = v;
            return this;
        }

        Builder routerCacheTtlMillis(long v) {
            this.routerCacheTtlMillis = v;
            return this;
        }

        Builder nodeConnectTimeoutMillis(int v) {
            this.nodeConnectTimeoutMillis = v;
            return this;
        }

        Builder nodeReadTimeoutMillis(int v) {
            this.nodeReadTimeoutMillis = v;
            return this;
        }

        Builder clientConnectionsPerNode(int v) {
            if (v < 1) { throw new IllegalArgumentException("client.connections.per.node must be positive"); }
            this.clientConnectionsPerNode = v;
            return this;
        }

        Builder clientMaxConcurrentRequests(int v) {
            if (v < 1) { throw new IllegalArgumentException("client.max.concurrent.requests must be positive"); }
            this.clientMaxConcurrentRequests = v;
            return this;
        }

        Builder clientAcquireTimeoutMillis(long v) {
            if (v < 1) { throw new IllegalArgumentException("client.acquire.timeout.millis must be positive"); }
            this.clientAcquireTimeoutMillis = v;
            return this;
        }

        Builder clientRequestTimeoutMillis(long v) {
            if (v < 1) { throw new IllegalArgumentException("client.request.timeout.millis must be positive"); }
            this.clientRequestTimeoutMillis = v;
            return this;
        }

        Builder routerUnownedRetryMillis(long v) {
            this.routerUnownedRetryMillis = v;
            return this;
        }

        Builder security(SecurityConfig v) {
            this.security = v;
            return this;
        }

        Builder s3AuthEnabled(boolean v) {
            this.s3AuthEnabled = v;
            return this;
        }

        Builder s3AllowAnonymous(boolean v) {
            this.s3AllowAnonymous = v;
            return this;
        }

        Builder s3StsEnabled(boolean v) {
            this.s3StsEnabled = v;
            return this;
        }

        Builder s3StsMaxDurationSeconds(int v) {
            if (v < 900 || v > 129_600) {
                throw new IllegalArgumentException(
                        "s3.sts.max-duration-seconds must be between 900 and 129600");
            }
            this.s3StsMaxDurationSeconds = v;
            return this;
        }

        Builder s3AuthAnyRegion(boolean v) {
            this.s3AuthAnyRegion = v;
            return this;
        }

        S3GatewayConfig build() {
            if (maxFrameSizeBytes <= Message.INLINE_DATA_OVERHEAD_BYTES) {
                throw new IllegalArgumentException("max.frame.size.bytes must exceed "
                        + Message.INLINE_DATA_OVERHEAD_BYTES + " (the per-frame metadata reserve)");
            }
            return new S3GatewayConfig(this);
        }
    }
}
