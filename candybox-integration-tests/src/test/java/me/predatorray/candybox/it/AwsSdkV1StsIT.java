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
package me.predatorray.candybox.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.HttpMethod;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.auth.BasicSessionCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.amazonaws.services.securitytoken.AWSSecurityTokenService;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceClientBuilder;
import com.amazonaws.services.securitytoken.model.AWSSecurityTokenServiceException;
import com.amazonaws.services.securitytoken.model.AssumeRoleRequest;
import com.amazonaws.services.securitytoken.model.Credentials;
import com.amazonaws.services.securitytoken.model.GetSessionTokenRequest;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Date;
import java.util.Map;
import java.util.Properties;
import me.predatorray.candybox.bookkeeper.bk.BookKeeperLedgerStore;
import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
import me.predatorray.candybox.protocol.FrameCodec;
import me.predatorray.candybox.protocol.transport.TcpTransport;
import me.predatorray.candybox.protocol.transport.TcpTransportServer;
import me.predatorray.candybox.s3.S3Gateway;
import me.predatorray.candybox.s3.S3GatewayConfig;
import me.predatorray.candybox.server.CandyboxNode;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Temporary credentials end to end with the AWS SDK for Java v1, the flow the Paimon MinIO fixture
 * uses: its STS client calls {@code AssumeRole} on the S3 endpoint, and an S3 client then signs with
 * the returned key, secret and session token (header and presigned forms), against the full stack.
 */
class AwsSdkV1StsIT {

    private static EmbeddedBookKeeper bookKeeper;
    private static TestingServer zookeeper;
    private static CandyboxNode node;
    private static TcpTransportServer transportServer;
    private static TcpTransport transport;
    private static ZooKeeperCoordinationService nodeCoord;
    private static ZooKeeperCoordinationService clientCoord;
    private static BookKeeperLedgerStore store;
    private static CandyboxClient client;
    private static S3Gateway gateway;
    private static Path credentialsDir;
    private static String endpoint;

    @BeforeAll
    static void start() throws Exception {
        bookKeeper = new EmbeddedBookKeeper(3);
        zookeeper = new TestingServer(true);
        CandyboxConfig config = CandyboxConfig.builder().build();
        int nodePort = freePort();
        store = new BookKeeperLedgerStore(bookKeeper.clientConfiguration(),
                "candybox".getBytes(StandardCharsets.UTF_8));
        nodeCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        node = new CandyboxNode(1, config, store, nodeCoord, SystemClock.INSTANCE, "127.0.0.1:" + nodePort);
        transportServer = new TcpTransportServer(nodePort, node.requestHandler(), new FrameCodec());
        transport = new TcpTransport();
        clientCoord = new ZooKeeperCoordinationService(zookeeper.getConnectString(), SystemClock.INSTANCE);
        client = new CandyboxClient(transport, clientCoord, config);

        credentialsDir = Files.createTempDirectory("candybox-sts-it");
        Path credentials = credentialsDir.resolve("credentials.properties");
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        Files.writeString(credentials, "s3.key.AKIDALICE.secret=alice-secret\n"
                + "s3.key.AKIDALICE.principal=User:alice\n"
                + "s3.key.AKIDBOB.secret=bob-secret\n"
                + "s3.key.AKIDBOB.principal=User:bob\n"
                + "s3.sts.key.k1=" + Base64.getEncoder().encodeToString(key) + "\n");
        Properties props = new Properties();
        props.setProperty("zookeeper.connect", zookeeper.getConnectString());
        props.setProperty("s3.bind", "127.0.0.1:0");
        props.setProperty("s3.auth.enabled", "true");
        props.setProperty("s3.sts.enabled", "true");
        props.setProperty("auth.credentials.file", credentials.toString());
        gateway = new S3Gateway(S3GatewayConfig.fromProperties(props, Map.of()), client);
        gateway.start();
        endpoint = "http://127.0.0.1:" + gateway.port();
    }

    @AfterAll
    static void stop() throws Exception {
        for (AutoCloseable c : new AutoCloseable[] {gateway, client, transport, transportServer, node,
                nodeCoord, clientCoord, store, zookeeper, bookKeeper}) {
            if (c != null) {
                try {
                    c.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
        }
        if (credentialsDir != null) {
            try (var files = Files.walk(credentialsDir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    @Test
    void assumeRoleCredentialsWorkForS3HeaderAndPresignedRequests() throws Exception {
        Credentials creds = sts("AKIDALICE", "alice-secret").assumeRole(new AssumeRoleRequest()
                .withRoleArn("arn:aws:iam::123456789012:role/paimon")
                .withRoleSessionName("paimon-test")
                .withDurationSeconds(900)).getCredentials();
        assertThat(creds.getAccessKeyId()).startsWith("ASIA");
        assertThat(creds.getSessionToken()).isNotBlank();
        long remaining = creds.getExpiration().getTime() - System.currentTimeMillis();
        assertThat(remaining).isBetween(800_000L, 960_000L);

        AmazonS3 s3 = s3(new BasicSessionCredentials(creds.getAccessKeyId(),
                creds.getSecretAccessKey(), creds.getSessionToken()));
        try {
            s3.createBucket("sts-alice");
            s3.putObject("sts-alice", "hello.txt", "hello via a session");
            assertThat(s3.getObjectAsString("sts-alice", "hello.txt")).isEqualTo("hello via a session");
            // Ownership is the caller's identity, not a separate role principal.
            AmazonS3 alice = s3(new BasicAWSCredentials("AKIDALICE", "alice-secret"));
            assertThat(alice.listBuckets()).extracting(b -> b.getName()).contains("sts-alice");
            alice.shutdown();

            URL url = s3.generatePresignedUrl("sts-alice", "hello.txt",
                    new Date(System.currentTimeMillis() + 300_000), HttpMethod.GET);
            assertThat(url.getQuery()).contains("X-Amz-Security-Token=");
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            try (InputStream in = conn.getInputStream()) {
                assertThat(conn.getResponseCode()).isEqualTo(200);
                assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8))
                        .isEqualTo("hello via a session");
            }
        } finally {
            s3.shutdown();
        }
    }

    @Test
    void sessionsAreBoundedByTheCallerAndCannotBeForged() {
        Credentials bob = sts("AKIDBOB", "bob-secret")
                .getSessionToken(new GetSessionTokenRequest().withDurationSeconds(900))
                .getCredentials();
        AmazonS3 alice = s3(new BasicAWSCredentials("AKIDALICE", "alice-secret"));
        AmazonS3 asBob = s3(new BasicSessionCredentials(bob.getAccessKeyId(),
                bob.getSecretAccessKey(), bob.getSessionToken()));
        AmazonS3 forged = s3(new BasicSessionCredentials(bob.getAccessKeyId(),
                bob.getSecretAccessKey(), bob.getSessionToken().substring(1)));
        try {
            alice.createBucket("sts-private");
            alice.putObject("sts-private", "secret.txt", "for alice only");
            assertThatThrownBy(() -> asBob.getObjectAsString("sts-private", "secret.txt"))
                    .isInstanceOfSatisfying(AmazonS3Exception.class,
                            e -> assertThat(e.getStatusCode()).isEqualTo(403));
            assertThatThrownBy(() -> forged.listBuckets())
                    .isInstanceOfSatisfying(AmazonS3Exception.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo("InvalidToken"));
            // A session cannot mint further sessions.
            assertThatThrownBy(() -> AWSSecurityTokenServiceClientBuilder.standard()
                    .withCredentials(new AWSStaticCredentialsProvider(new BasicSessionCredentials(
                            bob.getAccessKeyId(), bob.getSecretAccessKey(), bob.getSessionToken())))
                    .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(endpoint,
                            "us-east-1"))
                    .build().getSessionToken())
                    .isInstanceOfSatisfying(AWSSecurityTokenServiceException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo("AccessDenied"));
            assertThatThrownBy(() -> sts("AKIDALICE", "alice-secret").assumeRole(new AssumeRoleRequest()
                    .withRoleArn("arn:aws:iam::123456789012:role/paimon")
                    .withRoleSessionName("too-short").withDurationSeconds(600)))
                    .isInstanceOfSatisfying(AWSSecurityTokenServiceException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo("ValidationError"));
        } finally {
            alice.shutdown();
            asBob.shutdown();
            forged.shutdown();
        }
    }

    private static AWSSecurityTokenService sts(String accessKeyId, String secret) {
        return AWSSecurityTokenServiceClientBuilder.standard()
                .withCredentials(new AWSStaticCredentialsProvider(
                        new BasicAWSCredentials(accessKeyId, secret)))
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(endpoint,
                        "us-east-1"))
                .withClientConfiguration(new ClientConfiguration().withMaxErrorRetry(0))
                .build();
    }

    private static AmazonS3 s3(com.amazonaws.auth.AWSCredentials credentials) {
        return AmazonS3ClientBuilder.standard()
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(endpoint,
                        "us-east-1"))
                .withPathStyleAccessEnabled(true)
                .withCredentials(new AWSStaticCredentialsProvider(credentials))
                .withClientConfiguration(new ClientConfiguration().withMaxErrorRetry(0))
                .build();
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
