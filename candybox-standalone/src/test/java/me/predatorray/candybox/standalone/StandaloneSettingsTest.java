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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;
import me.predatorray.candybox.common.config.LedgerRole;
import me.predatorray.candybox.common.config.QuorumConfig;
import me.predatorray.candybox.s3.S3GatewayConfig;
import me.predatorray.candybox.server.ServerConfig;
import org.junit.jupiter.api.Test;

class StandaloneSettingsTest {

    private static final String ZK = "127.0.0.1:2181";
    private static final String META = "zk://127.0.0.1:2181/ledgers";

    @Test
    void defaultsMatchTheDocumentedImageContract() {
        StandaloneSettings s = StandaloneSettings.fromEnv(Map.of());

        assertThat(s.accessKey()).isEqualTo("candybox");
        assertThat(s.secretKey()).isEqualTo("candyboxsecret");
        assertThat(s.initialBuckets()).isEmpty();
        assertThat(s.bookies()).isEqualTo(1);
        assertThat(s.zkPort()).isEqualTo(2181);
        assertThat(s.nodePort()).isEqualTo(9709);
        assertThat(s.nodeHealthPort()).isEqualTo(9710);
        assertThat(s.s3HealthPort()).isEqualTo(9712);
        assertThat(s.quorum()).isEqualTo("1/1/1");
        assertThat(s.usesDefaultSecret()).isTrue();
        assertThat(StandaloneSettings.fromEnv(Map.of("CANDYBOX_S3_SECRET_KEY", "x"))
                .usesDefaultSecret()).isFalse();
    }

    @Test
    void readsCredentialsBucketsAndPortsFromTheEnvironment() {
        StandaloneSettings s = StandaloneSettings.fromEnv(Map.of(
                "CANDYBOX_S3_ACCESS_KEY", "minioadmin",
                "CANDYBOX_S3_SECRET_KEY", "minioadmin",
                "CANDYBOX_S3_INITIAL_BUCKETS", " warehouse, test-bucket ,,warehouse",
                "CANDYBOX_STANDALONE_BOOKIES", "3",
                "CANDYBOX_STANDALONE_ZK_PORT", "12181",
                "CANDYBOX_STANDALONE_S3_HEALTH_PORT", "19712"));

        assertThat(s.accessKey()).isEqualTo("minioadmin");
        assertThat(s.initialBuckets()).containsExactly("warehouse", "test-bucket");
        assertThat(s.quorum()).isEqualTo("3/3/2");
        assertThat(s.zkPort()).isEqualTo(12181);
        assertThat(s.s3HealthPort()).isEqualTo(19712);
        assertThat(s.credentials())
                .containsEntry("s3.key.minioadmin.secret", "minioadmin")
                .containsEntry("s3.key.minioadmin.principal", "User:minioadmin");
    }

    @Test
    void rejectsInvalidSettings() {
        assertThatThrownBy(() -> StandaloneSettings.fromEnv(
                Map.of("CANDYBOX_S3_INITIAL_BUCKETS", "ok-bucket,Not_A_Bucket")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CANDYBOX_S3_INITIAL_BUCKETS")
                .hasMessageContaining("Not_A_Bucket");
        assertThatThrownBy(() -> StandaloneSettings.fromEnv(Map.of("CANDYBOX_STANDALONE_BOOKIES", "0")))
                .hasMessageContaining("CANDYBOX_STANDALONE_BOOKIES");
        assertThatThrownBy(() -> StandaloneSettings.fromEnv(Map.of("CANDYBOX_STANDALONE_ZK_PORT", "x")))
                .hasMessageContaining("CANDYBOX_STANDALONE_ZK_PORT");
        assertThatThrownBy(() -> StandaloneSettings.fromEnv(
                Map.of("CANDYBOX_STANDALONE_NODE_PORT", "70000")))
                .hasMessageContaining("CANDYBOX_STANDALONE_NODE_PORT");
    }

    @Test
    void nodeIsWiredToTheEmbeddedClusterWhateverTheEnvironmentSays() {
        StandaloneSettings s = StandaloneSettings.fromEnv(Map.of("CANDYBOX_STANDALONE_BOOKIES", "3"));
        Map<String, String> env = Map.of(
                "CANDYBOX_ZOOKEEPER_CONNECT", "elsewhere:2181",
                "CANDYBOX_HEALTH_PORT", "1",
                "CANDYBOX_NODE_ID", "7",
                "CANDYBOX_PARTITIONS_PER_BOX_DEFAULT", "4",
                "CANDYBOX_STREAMED_UPLOADS_MAX_OPEN", "32");

        ServerConfig node = s.nodeConfig(ZK, META, Path.of("/tmp/sa"), env);

        assertThat(node.nodeId()).isEqualTo(1);
        assertThat(node.zookeeperConnect()).isEqualTo(ZK);
        assertThat(node.coordinationConnect()).isEqualTo(ZK);
        assertThat(node.metadataServiceUri()).isEqualTo(META);
        assertThat(node.bindHost()).isEqualTo("127.0.0.1");
        assertThat(node.bindPort()).isEqualTo(9709);
        assertThat(node.advertisedAddress()).isEqualTo("127.0.0.1:9709");
        assertThat(node.healthPort()).isEqualTo(9710);
        for (LedgerRole role : LedgerRole.values()) {
            assertThat(node.tuning().quorum(role)).isEqualTo(new QuorumConfig(3, 3, 2));
        }
        // No balancer: it races createBox on the single node (PR #278 review, B1).
        assertThat(node.tuning().balancerIntervalMillis()).isZero();
        // Ordinary tuning keys still pass through.
        assertThat(node.tuning().partitionsPerBoxDefault()).isEqualTo(4);
        assertThat(node.tuning().streamedUploadsMaxOpen()).isEqualTo(32);
    }

    @Test
    void gatewayDefaultsToSigV4WithTheGeneratedCredentialsButHonoursOverrides() {
        StandaloneSettings s = StandaloneSettings.fromEnv(Map.of());
        Path generated = Path.of("/tmp/generated.properties");

        S3GatewayConfig defaults = s.gatewayConfig(ZK, generated, Map.of("CANDYBOX_HEALTH_PORT", "1"));
        assertThat(defaults.s3AuthEnabled()).isTrue();
        assertThat(defaults.s3AuthAnyRegion()).isTrue();
        assertThat(defaults.security().credentialsFile()).isEqualTo(generated);
        assertThat(defaults.bindHost()).isEqualTo("127.0.0.1");
        assertThat(defaults.bindPort()).isEqualTo(9711);
        assertThat(defaults.healthPort()).isEqualTo(9712);
        assertThat(defaults.zookeeperConnect()).isEqualTo(ZK);
        assertThat(defaults.region()).isEqualTo("us-east-1");
        assertThat(defaults.maxStreamedUploads())
                .isEqualTo(S3GatewayConfig.DEFAULT_MAX_STREAMED_UPLOADS);

        S3GatewayConfig overridden = s.gatewayConfig(ZK, generated, Map.of(
                "CANDYBOX_S3_REGION", "eu-west-1",
                "CANDYBOX_S3_AUTH_ANY_REGION", "false",
                "CANDYBOX_S3_BIND", "0.0.0.0:19711",
                "CANDYBOX_AUTH_CREDENTIALS_FILE", "/etc/candybox/creds.properties",
                "CANDYBOX_ZOOKEEPER_CONNECT", "elsewhere:2181",
                "CANDYBOX_S3_STREAMED_UPLOADS_MAX", "8"));
        assertThat(overridden.maxStreamedUploads()).isEqualTo(8);
        assertThat(overridden.region()).isEqualTo("eu-west-1");
        assertThat(overridden.s3AuthAnyRegion()).isFalse();
        assertThat(overridden.bindPort()).isEqualTo(19711);
        assertThat(overridden.security().credentialsFile())
                .isEqualTo(Path.of("/etc/candybox/creds.properties"));
        assertThat(overridden.zookeeperConnect()).isEqualTo(ZK);
    }
}
