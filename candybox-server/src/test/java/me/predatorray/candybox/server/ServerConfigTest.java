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
package me.predatorray.candybox.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.protocol.transport.TcpTransportServer;
import me.predatorray.candybox.server.HealthServer;
import org.junit.jupiter.api.Test;

class ServerConfigTest {

    private static Properties props(String... kv) {
        Properties p = new Properties();
        for (int i = 0; i < kv.length; i += 2) {
            p.setProperty(kv[i], kv[i + 1]);
        }
        return p;
    }

    @Test
    void appliesDocumentedDefaultsAndDerivesEndpoints() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk1:2181", "node.id", "7"), Map.of());

        assertThat(cfg.nodeId()).isEqualTo(7);
        assertThat(cfg.bindHost()).isEqualTo("0.0.0.0");
        assertThat(cfg.bindPort()).isEqualTo(ServerConfig.DEFAULT_PORT);
        assertThat(cfg.healthPort()).isEqualTo(ServerConfig.DEFAULT_HEALTH_PORT);
        // BK metadata URI and coordination connect default to the shared ZK endpoint.
        assertThat(cfg.metadataServiceUri()).isEqualTo("zk://zk1:2181/ledgers");
        assertThat(cfg.coordinationConnect()).isEqualTo("zk1:2181");
        // Advertised address falls back to the bind address.
        assertThat(cfg.advertisedAddress()).isEqualTo("0.0.0.0:" + ServerConfig.DEFAULT_PORT);
    }

    @Test
    void environmentVariablesOverrideFileValues() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "file-zk:2181", "node.id", "1", "server.bind", "0.0.0.0:1111"),
                Map.of("CANDYBOX_SERVER_BIND", "0.0.0.0:9000",
                        "CANDYBOX_ZOOKEEPER_CONNECT", "env-zk:2181",
                        "CANDYBOX_ADVERTISED", "pod-3.candybox:9000"));

        assertThat(cfg.bindPort()).isEqualTo(9000);
        assertThat(cfg.zookeeperConnect()).isEqualTo("env-zk:2181");
        assertThat(cfg.metadataServiceUri()).isEqualTo("zk://env-zk:2181/ledgers");
        assertThat(cfg.advertisedAddress()).isEqualTo("pod-3.candybox:9000");
    }

    @Test
    void streamedUploadLimitsDefaultAndAreConfigurable() {
        CandyboxConfig defaults = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1"), Map.of()).tuning();
        assertThat(defaults.streamedUploadsMaxOpen()).isEqualTo(StreamedUploads.DEFAULT_MAX_OPEN);
        assertThat(defaults.streamedUploadsIdleTimeoutMillis())
                .isEqualTo(StreamedUploads.DEFAULT_IDLE_TIMEOUT_MILLIS);
        CandyboxConfig tuned = ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181",
                "node.id", "1", "streamed.uploads.max.open", "16"),
                Map.of("CANDYBOX_STREAMED_UPLOADS_IDLE_TIMEOUT_MILLIS", "60000")).tuning();
        assertThat(tuned.streamedUploadsMaxOpen()).isEqualTo(16);
        assertThat(tuned.streamedUploadsIdleTimeoutMillis()).isEqualTo(60_000L);
    }

    @Test
    void backgroundMaintenanceIsOnByDefault() {
        assertThat(ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181", "node.id", "1"), Map.of())
                .tuning().compactionIntervalMillis())
                .isEqualTo(ServerConfig.DEFAULT_MAINTENANCE_INTERVAL_MILLIS)
                .isEqualTo(15_000L);
    }

    @Test
    void maintenanceIntervalCanBeDisabledByFileOrEnv() {
        assertThat(ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1", "compaction.interval.millis", "0"),
                Map.of()).tuning().compactionIntervalMillis()).isZero();
        assertThat(ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181", "node.id", "1"),
                Map.of("CANDYBOX_COMPACTION_INTERVAL_MILLIS", "0")).tuning().compactionIntervalMillis())
                .isZero();
    }

    @Test
    void resolvesNodeIdFromHostnameOrdinalWhenUnset() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181"),
                Map.of("HOSTNAME", "candybox-statefulset-12"));

        assertThat(cfg.nodeId()).isEqualTo(12);
    }

    @Test
    void explicitNodeIdEnvBeatsHostnameOrdinal() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181"),
                Map.of("HOSTNAME", "candybox-9", "CANDYBOX_NODE_ID", "42"));

        assertThat(cfg.nodeId()).isEqualTo(42);
    }

    @Test
    void failsWhenNodeIdCannotBeResolved() {
        assertThatThrownBy(() -> ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181"), Map.of("HOSTNAME", "no-ordinal-here")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("node.id");
    }

    @Test
    void failsWhenZookeeperConnectMissing() {
        assertThatThrownBy(() -> ServerConfig.fromProperties(props("node.id", "1"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("zookeeper.connect");
    }

    @Test
    void mapsTuningKeysOntoCandyboxConfig() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "compaction.interval.millis", "5000",
                        "memtable.flush.threshold.bytes", "1048576",
                        "compaction.target.file.size.bytes", "2097152"),
                Map.of());

        assertThat(cfg.tuning().compactionIntervalMillis()).isEqualTo(5000L);
        assertThat(cfg.tuning().memtableFlushThresholdBytes()).isEqualTo(1048576L);
        assertThat(cfg.tuning().compactionTargetFileSizeBytes()).isEqualTo(2097152L);
    }

    @Test
    void mapsTheDedicatedSyrupWriteThresholdFromFileAndEnvironment() {
        assertThat(ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181", "node.id", "1"),
                Map.of()).tuning().syrupDedicatedThresholdBytes()).isEqualTo(4L << 20);
        assertThat(ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181", "node.id", "1",
                "syrup.dedicated.threshold.bytes", "1048576"), Map.of()).tuning()
                .syrupDedicatedThresholdBytes()).isEqualTo(1048576L);
        assertThat(ServerConfig.fromProperties(props("zookeeper.connect", "zk:2181", "node.id", "1",
                "syrup.dedicated.threshold.bytes", "1048576"),
                Map.of("CANDYBOX_SYRUP_DEDICATED_THRESHOLD_BYTES", "0")).tuning()
                .syrupDedicatedThresholdBytes()).isZero();
    }

    @Test
    void appliesListenerDefaultsWhenUnset() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1"), Map.of());

        assertThat(cfg.transportOptions())
                .isEqualTo(TcpTransportServer.Options.defaults());
    }

    /** The four listener keys, each also reachable through its CANDYBOX_ environment form. */
    @Test
    void mapsListenerKeysOntoTransportOptions() {
        ServerConfig fromFile = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "server.io.threads", "3",
                        "server.handler.threads", "12",
                        "server.max.inflight.per.connection", "5",
                        "server.drain.timeout.millis", "2500"),
                Map.of());

        assertThat(fromFile.transportOptions()).isEqualTo(
                new TcpTransportServer.Options(3, 12, 5, Duration.ofMillis(2500)));

        ServerConfig fromEnv = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "server.handler.threads", "12"),
                Map.of("CANDYBOX_SERVER_IO_THREADS", "3",
                        "CANDYBOX_SERVER_HANDLER_THREADS", "99",
                        "CANDYBOX_SERVER_MAX_INFLIGHT_PER_CONNECTION", "5",
                        "CANDYBOX_SERVER_DRAIN_TIMEOUT_MILLIS", "2500"));

        assertThat(fromEnv.transportOptions()).isEqualTo(
                new TcpTransportServer.Options(3, 99, 5, Duration.ofMillis(2500)));
    }

    /** An unusable listener size is refused at load, not at the first connection. */
    @Test
    void rejectsAnUnusableListenerSize() {
        assertThatThrownBy(() -> ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "server.handler.threads", "0"),
                Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("handlerThreads must be positive");
    }

    @Test
    void parsesPerRoleQuorumOverrides() {
        ServerConfig cfg = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "quorum.wal", "1/1/1",
                        "quorum.syrup", "3/2/1"),
                Map.of());

        var wal = cfg.tuning().quorum(me.predatorray.candybox.common.config.LedgerRole.WAL);
        assertThat(wal.ensembleSize()).isEqualTo(1);
        assertThat(wal.writeQuorum()).isEqualTo(1);
        assertThat(wal.ackQuorum()).isEqualTo(1);
        var syrup = cfg.tuning().quorum(me.predatorray.candybox.common.config.LedgerRole.SYRUP);
        assertThat(syrup.ensembleSize()).isEqualTo(3);
        assertThat(syrup.ackQuorum()).isEqualTo(1);
        // Roles left unset keep their documented defaults (SSTABLE 3/2/2).
        var sstable = cfg.tuning().quorum(me.predatorray.candybox.common.config.LedgerRole.SSTABLE);
        assertThat(sstable.ensembleSize()).isEqualTo(3);
    }

    @Test
    void rejectsMalformedQuorumOverride() {
        assertThatThrownBy(() -> ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1", "quorum.wal", "1/1"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quorum.wal");
    }

    @Test
    void collectsBookkeeperClientPassthroughFromFileAndEnv() {
        ServerConfig config = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "bookkeeper.client.tlsProvider", "OpenSSL",
                        "bookkeeper.client.clientAuthProviderFactoryClass",
                        "org.apache.bookkeeper.sasl.SASLClientProviderFactory"),
                Map.of("CANDYBOX_BOOKKEEPER_CLIENT_tlsTrustStore", "/tls/ca.crt",
                        // env wins over the file for the same BK key
                        "CANDYBOX_BOOKKEEPER_CLIENT_tlsProvider", "JDK"));

        assertThat(config.bookkeeperClientProps())
                .containsEntry("tlsProvider", "JDK")
                .containsEntry("clientAuthProviderFactoryClass",
                        "org.apache.bookkeeper.sasl.SASLClientProviderFactory")
                .containsEntry("tlsTrustStore", "/tls/ca.crt")
                .hasSize(3);
        // non-passthrough keys stay out of it
        assertThat(config.bookkeeperClientProps()).doesNotContainKey("metadataServiceUri");
    }

    @Test
    void parsesZookeeperAuthKeys() {
        ServerConfig config = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1",
                        "zookeeper.auth.scheme", "digest",
                        "zookeeper.auth.credentials", "candybox:pw"),
                Map.of());
        assertThat(config.security().zkAuthScheme()).isEqualTo("digest");
        assertThat(config.security().zkAuthCredentials()).isEqualTo("candybox:pw");
        // ACLs default on once a scheme is configured.
        assertThat(config.security().zkAclEnabled()).isTrue();

        ServerConfig open = ServerConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "node.id", "1"), Map.of());
        assertThat(open.security().zkAuthScheme()).isNull();
        assertThat(open.security().zkAclEnabled()).isFalse();
    }

    @Test
    void rendersPrometheusMetricsWithBoxAndNodeLabels() {
        String text = HealthServer.renderMetrics(3, Map.of("alpha",
                new me.predatorray.candybox.lsm.engine.BoxEngineStats(5, 1, 9, 2, 0, 1, 0, 0)));

        assertThat(text).contains("# TYPE candybox_puts_total counter");
        assertThat(text).contains("candybox_puts_total{node=\"3\",box=\"alpha\"} 5");
        assertThat(text).contains("candybox_owned_boxes{node=\"3\"} 1");
    }
}
