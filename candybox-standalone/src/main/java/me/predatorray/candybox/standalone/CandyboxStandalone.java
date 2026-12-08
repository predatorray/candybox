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
package me.predatorray.candybox.standalone;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import me.predatorray.candybox.bookkeeper.bk.LocalBookKeeperCluster;
import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.FileCredentialStore;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.S3Key;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
import me.predatorray.candybox.protocol.FrameCodec;
import me.predatorray.candybox.protocol.transport.TcpTransport;
import me.predatorray.candybox.s3.S3GatewayConfig;
import me.predatorray.candybox.s3.S3GatewayMain;
import me.predatorray.candybox.server.CandyboxServer;
import me.predatorray.candybox.server.ServerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs a whole Candybox cluster in one JVM for development and tests, like {@code minio server}:
 * an embedded ZooKeeper and in-process bookies ({@link LocalBookKeeperCluster}), one storage node
 * and the SigV4 S3 gateway. See {@link StandaloneSettings} for the environment it reads.
 *
 * <p><b>Not for production.</b> Data lives in fresh directories under {@code java.io.tmpdir}, is
 * not fsynced, and is deleted on a clean shutdown (a killed process leaves its directories
 * behind); every start is an empty cluster. The embedded ZooKeeper and bookies listen on all
 * interfaces without authentication. There is no
 * replication beyond the in-process bookies and no failover.
 *
 * <p>Startup order: BookKeeper and ZooKeeper, the node, the initial buckets, then the gateway, so
 * that the gateway's {@code /readyz} answering 200 means the initial buckets exist.
 */
public final class CandyboxStandalone implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CandyboxStandalone.class);

    private static final Duration CLUSTER_START_TIMEOUT = Duration.ofSeconds(60);

    private final LocalBookKeeperCluster cluster;
    private final CandyboxServer.RunningServer node;
    private final S3GatewayMain.RunningServer gateway;
    private final Path credentialsFile;
    private final AtomicBoolean closed = new AtomicBoolean();

    private CandyboxStandalone(LocalBookKeeperCluster cluster, CandyboxServer.RunningServer node,
                               S3GatewayMain.RunningServer gateway, Path credentialsFile) {
        this.cluster = cluster;
        this.node = node;
        this.gateway = gateway;
        this.credentialsFile = credentialsFile;
    }

    public static void main(String[] args) {
        CandyboxStandalone standalone = start(System.getenv());
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            standalone.close();
            stopped.countDown();
        }, "candybox-standalone-shutdown"));
        try {
            stopped.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Starts every component, reading settings from {@code env}; closes what started on failure. */
    public static CandyboxStandalone start(Map<String, String> env) {
        long startNanos = System.nanoTime();
        StandaloneSettings settings = StandaloneSettings.fromEnv(env);
        Path dataDir = Path.of(System.getProperty("java.io.tmpdir"));
        LOG.warn("Starting Candybox STANDALONE (development and testing only: data is throwaway, "
                + "not fsynced, and deleted on shutdown); data under {}", dataDir.toAbsolutePath());

        LocalBookKeeperCluster cluster = null;
        CandyboxServer.RunningServer node = null;
        Path credentialsFile = null;
        try {
            cluster = LocalBookKeeperCluster.start(settings.zkPort(), settings.bookies(),
                    CLUSTER_START_TIMEOUT);
            LOG.info("Embedded ZooKeeper on {} with {} bookie(s); ledger quorum {}",
                    cluster.zookeeperConnect(), settings.bookies(), settings.quorum());

            ServerConfig nodeConfig = settings.nodeConfig(cluster.zookeeperConnect(),
                    cluster.metadataServiceUri(), dataDir, env);
            node = CandyboxServer.start(nodeConfig);

            credentialsFile = writeCredentials(settings, dataDir);
            S3GatewayConfig gatewayConfig = settings.gatewayConfig(cluster.zookeeperConnect(),
                    credentialsFile, env);
            if (gatewayConfig.s3AuthEnabled() && gatewayConfig.security().credentialsFile()
                    .equals(credentialsFile) && settings.usesDefaultSecret()) {
                LOG.warn("Using the well-known default S3 secret for access key '{}'; set "
                        + "CANDYBOX_S3_SECRET_KEY before exposing port {} beyond this machine",
                        settings.accessKey(), gatewayConfig.bindPort());
            }
            createInitialBuckets(settings, nodeConfig, gatewayConfig);

            S3GatewayMain.RunningServer gateway = S3GatewayMain.start(gatewayConfig);
            LOG.info("Candybox standalone is up in {} ms: S3 on :{} (region {}, SigV4 {}), "
                            + "readiness on :{}/readyz",
                    Duration.ofNanos(System.nanoTime() - startNanos).toMillis(), gateway.s3Port(),
                    gatewayConfig.region(), gatewayConfig.s3AuthEnabled() ? "on" : "off",
                    gateway.healthPort());
            return new CandyboxStandalone(cluster, node, gateway, credentialsFile);
        } catch (RuntimeException e) {
            closeQuietly(node);
            closeQuietly(cluster);
            deleteQuietly(credentialsFile);
            throw e;
        }
    }

    /** The bound S3 port. */
    public int s3Port() {
        return gateway.s3Port();
    }

    /** The bound gateway health port ({@code /healthz}, {@code /readyz}, {@code /metrics}). */
    public int s3HealthPort() {
        return gateway.healthPort();
    }

    /** Stops the gateway, the node and the embedded cluster, deleting its data. Idempotent. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        LOG.info("Stopping Candybox standalone");
        closeQuietly(gateway);
        closeQuietly(node);
        closeQuietly(cluster);
        deleteQuietly(credentialsFile);
    }

    private static Path writeCredentials(StandaloneSettings settings, Path dataDir) {
        try {
            Path file = Files.createTempFile(dataDir, "candybox-standalone-credentials-",
                    ".properties");
            try {
                Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException e) {
                // not a POSIX file system; the temp file's default permissions apply
            }
            try (OutputStream out = Files.newOutputStream(file)) {
                settings.credentials().store(out, "Generated by candybox-standalone");
            }
            return file;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write the standalone credentials file", e);
        }
    }

    /**
     * Creates the initial buckets through a client of the node, owned by the access key's
     * principal (as an S3 CreateBucket by that key would be), so ListBuckets shows them.
     */
    private static void createInitialBuckets(StandaloneSettings settings, ServerConfig nodeConfig,
                                             S3GatewayConfig gatewayConfig) {
        if (settings.initialBuckets().isEmpty()) {
            return;
        }
        Principal owner = bucketOwner(settings, gatewayConfig);
        try (ZooKeeperCoordinationService coordination = new ZooKeeperCoordinationService(
                     nodeConfig.coordinationConnect(), SystemClock.INSTANCE);
             TcpTransport transport = new TcpTransport(
                     new FrameCodec(nodeConfig.tuning().maxFrameSizeBytes()));
             CandyboxClient client = new CandyboxClient(transport, coordination,
                     CandyboxConfig.builder().build())) {
            for (String bucket : settings.initialBuckets()) {
                client.createBox(bucket);
                if (gatewayConfig.s3AuthEnabled()) {
                    client.setBoxAcl(bucket, BoxAcl.privateTo(owner));
                }
                LOG.info("Created initial bucket {} owned by {}", bucket, owner);
            }
        }
    }

    private static Principal bucketOwner(StandaloneSettings settings, S3GatewayConfig gatewayConfig) {
        Path file = gatewayConfig.security().credentialsFile();
        if (gatewayConfig.s3AuthEnabled() && file != null) {
            return new FileCredentialStore(file).s3Key(settings.accessKey())
                    .map(S3Key::principal)
                    .orElseThrow(() -> new IllegalArgumentException("CANDYBOX_S3_ACCESS_KEY '"
                            + settings.accessKey() + "' is not in the credentials file " + file
                            + ", so it cannot own CANDYBOX_S3_INITIAL_BUCKETS"));
        }
        return Principal.user(settings.accessKey());
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.warn("Error closing {}: {}", closeable.getClass().getSimpleName(), e.toString());
        }
    }

    private static void deleteQuietly(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            LOG.warn("Could not delete {}: {}", file, e.toString());
        }
    }
}
