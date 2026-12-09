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

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.s3.S3GatewayConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The launcher's helpers and its failure path; the happy path is StandaloneIT. */
class CandyboxStandaloneTest {

    private static final String ZK = "127.0.0.1:2181";

    @TempDir
    Path dir;

    @Test
    void writesAPrivateCredentialsFileTheGatewayCanRead() throws IOException {
        StandaloneSettings settings = StandaloneSettings.fromEnv(Map.of(
                "CANDYBOX_S3_ACCESS_KEY", "ak", "CANDYBOX_S3_SECRET_KEY", "s=cr:et"));

        Path file = CandyboxStandalone.writeCredentials(settings, dir);

        assertThat(file.getParent()).isEqualTo(dir);
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(file)))
                .isEqualTo("rw-------");
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(file)) {
            props.load(in);
        }
        assertThat(props).containsEntry("s3.key.ak.secret", "s=cr:et")
                .containsEntry("s3.key.ak.principal", "User:ak");

        S3GatewayConfig gateway = settings.gatewayConfig(ZK, file, Map.of());
        assertThat(CandyboxStandalone.bucketOwner(settings, gateway)).isEqualTo(Principal.user("ak"));
    }

    @Test
    void initialBucketOwnerComesFromACustomCredentialsFile() throws IOException {
        Path file = dir.resolve("creds.properties");
        Files.writeString(file, "s3.key.main.secret = x\ns3.key.main.principal = User:team-main\n");
        StandaloneSettings settings = StandaloneSettings.fromEnv(Map.of("CANDYBOX_S3_ACCESS_KEY", "main"));
        S3GatewayConfig gateway = settings.gatewayConfig(ZK, dir.resolve("unused"),
                Map.of("CANDYBOX_AUTH_CREDENTIALS_FILE", file.toString()));

        assertThat(CandyboxStandalone.bucketOwner(settings, gateway))
                .isEqualTo(Principal.user("team-main"));

        StandaloneSettings missing = StandaloneSettings.fromEnv(Map.of("CANDYBOX_S3_ACCESS_KEY", "nobody"));
        assertThatThrownBy(() -> CandyboxStandalone.bucketOwner(missing, gateway))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nobody");
    }

    @Test
    void withoutSigV4TheInitialBucketsBelongToTheAccessKeyUser() {
        StandaloneSettings settings = StandaloneSettings.fromEnv(Map.of());
        S3GatewayConfig gateway = settings.gatewayConfig(ZK, dir.resolve("unused"),
                Map.of("CANDYBOX_S3_AUTH_ENABLED", "false"));

        assertThat(CandyboxStandalone.bucketOwner(settings, gateway))
                .isEqualTo(Principal.user("candybox"));
    }

    @Test
    void quietHelpersTolerateNullsAndFailures() throws IOException {
        CandyboxStandalone.closeQuietly(null);
        AtomicInteger closes = new AtomicInteger();
        CandyboxStandalone.closeQuietly(() -> {
            closes.incrementAndGet();
            throw new IllegalStateException("boom");
        });
        assertThat(closes).hasValue(1);

        CandyboxStandalone.deleteQuietly(null);
        Path file = Files.createFile(dir.resolve("gone"));
        CandyboxStandalone.deleteQuietly(file);
        assertThat(file).doesNotExist();
        Path nonEmpty = Files.createDirectory(dir.resolve("non-empty"));
        Files.createFile(nonEmpty.resolve("child"));
        CandyboxStandalone.deleteQuietly(nonEmpty); // logged, not thrown
        assertThat(nonEmpty).exists();
    }

    @Test
    void startFailsCleanlyWhenTheZooKeeperPortIsTaken() throws IOException {
        try (ServerSocket taken = new ServerSocket(0)) {
            assertThatThrownBy(() -> CandyboxStandalone.start(Map.of(
                    "CANDYBOX_STANDALONE_ZK_PORT", Integer.toString(taken.getLocalPort()))))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void startRejectsInvalidSettingsBeforeStartingAnything() {
        assertThatThrownBy(() -> CandyboxStandalone.start(Map.of("CANDYBOX_STANDALONE_BOOKIES", "0")))
                .hasMessageContaining("CANDYBOX_STANDALONE_BOOKIES");
    }
}
