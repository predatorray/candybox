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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class S3GatewayConfigTest {

    private static Properties props(String... kv) {
        Properties p = new Properties();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            p.setProperty(kv[i], kv[i + 1]);
        }
        return p;
    }

    @Test
    void appliesDefaultsWhenOnlyTheRequiredKeyIsSet() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181"), Map.of());
        assertThat(c.bindHost()).isEqualTo("0.0.0.0");
        assertThat(c.bindPort()).isEqualTo(S3GatewayConfig.DEFAULT_PORT);
        assertThat(c.healthPort()).isEqualTo(S3GatewayConfig.DEFAULT_HEALTH_PORT);
        assertThat(c.region()).isEqualTo("us-east-1");
        assertThat(c.maxObjectBytes()).isEqualTo(S3GatewayConfig.DEFAULT_MAX_OBJECT_BYTES);
        assertThat(c.routerCacheTtlMillis()).isEqualTo(5_000L);
        assertThat(c.workerThreads()).isGreaterThanOrEqualTo(4);
        assertThat(c.zookeeperConnect()).isEqualTo("zk:2181");
        assertThat(c.nodeConnectTimeoutMillis()).isEqualTo(5_000);
        assertThat(c.nodeReadTimeoutMillis()).isEqualTo(120_000);
    }

    @Test
    void nodeTimeoutsAreConfigurable() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181",
                "node.connect.timeout.ms", "1500"), Map.of("CANDYBOX_NODE_READ_TIMEOUT_MS", "9000"));
        assertThat(c.nodeConnectTimeoutMillis()).isEqualTo(1_500);
        assertThat(c.nodeReadTimeoutMillis()).isEqualTo(9_000);
    }

    @Test
    void streamedUploadLimitsDefaultAndAreConfigurable() {
        S3GatewayConfig d = S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181"),
                Map.of());
        assertThat(d.maxStreamedUploads()).isEqualTo(S3GatewayConfig.DEFAULT_MAX_STREAMED_UPLOADS);
        assertThat(d.streamedUploadIdleTimeoutMillis()).isEqualTo(120_000L);
        S3GatewayConfig c = S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181",
                "s3.streamed-uploads.max", "3"),
                Map.of("CANDYBOX_S3_STREAMED_UPLOADS_MAX", "5",
                        "CANDYBOX_S3_STREAMED_UPLOADS_IDLE_TIMEOUT_MS", "30000"));
        assertThat(c.maxStreamedUploads()).isEqualTo(5);
        assertThat(c.streamedUploadIdleTimeoutMillis()).isEqualTo(30_000L);
        assertThatThrownBy(() -> S3GatewayConfig.fromProperties(props("zookeeper.connect",
                "zk:2181", "s3.streamed-uploads.max", "0"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parsesAllFileKeys() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(props(
                "zookeeper.connect", "zk:2181",
                "s3.bind", "10.0.0.1:8080",
                "health.port", "8081",
                "s3.region", "eu-west-1",
                "s3.max-object-bytes", "1048576",
                "s3.worker-threads", "16",
                "s3.router-cache-ttl-ms", "250"), Map.of());
        assertThat(c.bindHost()).isEqualTo("10.0.0.1");
        assertThat(c.bindPort()).isEqualTo(8080);
        assertThat(c.healthPort()).isEqualTo(8081);
        assertThat(c.region()).isEqualTo("eu-west-1");
        assertThat(c.maxObjectBytes()).isEqualTo(1_048_576L);
        assertThat(c.workerThreads()).isEqualTo(16);
        assertThat(c.routerCacheTtlMillis()).isEqualTo(250L);
    }

    @Test
    void environmentOverridesFileAndNormalizesDashesAndDots() {
        Properties file = props("zookeeper.connect", "file-zk:2181", "s3.region", "ap-south-1");
        Map<String, String> env = Map.of(
                "CANDYBOX_ZOOKEEPER_CONNECT", "env-zk:2181",
                "CANDYBOX_S3_BIND", "127.0.0.1:9999",
                "CANDYBOX_S3_MAX_OBJECT_BYTES", "42"); // dashes in key -> underscores in env name
        S3GatewayConfig c = S3GatewayConfig.fromProperties(file, env);
        assertThat(c.zookeeperConnect()).isEqualTo("env-zk:2181"); // env wins over file
        assertThat(c.region()).isEqualTo("ap-south-1");            // file value retained
        assertThat(c.bindPort()).isEqualTo(9999);
        assertThat(c.maxObjectBytes()).isEqualTo(42L);
    }

    @Test
    void anyRegionDefaultsOffAndIsSetFromFileOrEnvironment() {
        Properties base = props("zookeeper.connect", "zk:2181");
        assertThat(S3GatewayConfig.fromProperties(base, Map.of()).s3AuthAnyRegion()).isFalse();
        assertThat(S3GatewayConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "s3.auth.any-region", "true"), Map.of())
                .s3AuthAnyRegion()).isTrue();
        assertThat(S3GatewayConfig.fromProperties(base,
                Map.of("CANDYBOX_S3_AUTH_ANY_REGION", "true")).s3AuthAnyRegion()).isTrue();
        assertThat(S3GatewayConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "s3.auth.any-region", "true"),
                Map.of("CANDYBOX_S3_AUTH_ANY_REGION", "false")).s3AuthAnyRegion()).isFalse();
    }

    @Test
    void bindWithoutPortFallsBackToDefaultPort() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "s3.bind", "myhost"), Map.of());
        assertThat(c.bindHost()).isEqualTo("myhost");
        assertThat(c.bindPort()).isEqualTo(S3GatewayConfig.DEFAULT_PORT);
    }

    @Test
    void blankValuesAreIgnoredAndFallBackToDefaults() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(
                props("zookeeper.connect", "zk:2181", "s3.region", "  "), Map.of());
        assertThat(c.region()).isEqualTo("us-east-1");
    }

    @Test
    void missingZookeeperConnectIsRejected() {
        assertThatThrownBy(() -> S3GatewayConfig.fromProperties(new Properties(), Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("zookeeper.connect");
    }
    @Test
    void poolAndDeadlineLimitsAcceptPropertiesAndEnvironmentOverrides() {
        S3GatewayConfig c = S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181",
                "client.connections.per.node", "2", "client.max.concurrent.requests", "8",
                "client.acquire.timeout.millis", "100", "client.request.timeout.millis", "900"),
                Map.of("CANDYBOX_CLIENT_CONNECTIONS_PER_NODE", "3"));
        assertThat(c.clientConnectionsPerNode()).isEqualTo(3);
        assertThat(c.clientMaxConcurrentRequests()).isEqualTo(8);
        assertThat(c.clientAcquireTimeoutMillis()).isEqualTo(100);
        assertThat(c.clientRequestTimeoutMillis()).isEqualTo(900);
        assertThatThrownBy(() -> S3GatewayConfig.fromProperties(props("zookeeper.connect", "zk:2181",
                "client.connections.per.node", "0"), Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

}
