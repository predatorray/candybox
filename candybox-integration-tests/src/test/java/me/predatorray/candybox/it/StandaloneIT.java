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
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.amazonaws.services.s3.model.Bucket;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import me.predatorray.candybox.standalone.CandyboxStandalone;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The single-process standalone launcher (the {@code -standalone} image's entrypoint) end to end:
 * embedded ZooKeeper and three in-process bookies (so ledgers use a 3/3/2 quorum), the node and the
 * SigV4 gateway, driven by a real AWS SDK with the configured credentials.
 */
class StandaloneIT {

    private static final String ACCESS_KEY = "it-access";
    private static final String SECRET_KEY = "it-secret-key";

    private static CandyboxStandalone standalone;
    private static AmazonS3 s3;

    @BeforeAll
    static void start() {
        standalone = CandyboxStandalone.start(Map.of(
                "CANDYBOX_S3_ACCESS_KEY", ACCESS_KEY,
                "CANDYBOX_S3_SECRET_KEY", SECRET_KEY,
                "CANDYBOX_S3_INITIAL_BUCKETS", "warehouse",
                "CANDYBOX_S3_BIND", "127.0.0.1:0",
                "CANDYBOX_STANDALONE_BOOKIES", "3",
                "CANDYBOX_STANDALONE_ZK_PORT", Integer.toString(freePort()),
                "CANDYBOX_STANDALONE_NODE_PORT", Integer.toString(freePort()),
                "CANDYBOX_STANDALONE_NODE_HEALTH_PORT", Integer.toString(freePort()),
                "CANDYBOX_STANDALONE_S3_HEALTH_PORT", Integer.toString(freePort())));
        s3 = client(SECRET_KEY, "us-east-1");
    }

    @AfterAll
    static void stop() {
        if (s3 != null) {
            s3.shutdown();
        }
        if (standalone != null) {
            standalone.close();
        }
    }

    @Test
    void readinessTurnsGreenAndTheInitialBucketIsOwnedByTheAccessKey() throws Exception {
        assertThat(awaitReady()).isEqualTo(200);
        assertThat(s3.listBuckets()).extracting(Bucket::getName).contains("warehouse");

        s3.putObject("warehouse", "seed/hello.txt", "hello standalone");
        assertThat(s3.getObjectAsString("warehouse", "seed/hello.txt")).isEqualTo("hello standalone");
    }

    @Test
    void servesSigV4BucketAndObjectRoundTrips() throws Exception {
        awaitReady();
        s3.createBucket("it-bucket");
        s3.putObject("it-bucket", "a/b.txt", "payload");

        assertThat(s3.getObjectAsString("it-bucket", "a/b.txt")).isEqualTo("payload");
        assertThat(s3.listObjectsV2("it-bucket", "a/").getObjectSummaries())
                .extracting(o -> o.getKey()).containsExactly("a/b.txt");
    }

    /**
     * Test suites create buckets all the time. Regression for the PR #278 review (B1): with the
     * partition balancer running, it raced {@code createBox} and made some creates fail.
     */
    @Test
    void createsManyBucketsBackToBack() throws Exception {
        awaitReady();
        for (int i = 0; i < 20; i++) {
            String bucket = "burst-" + i;
            s3.createBucket(bucket);
            s3.putObject(bucket, "k", "v" + i);
            assertThat(s3.getObjectAsString(bucket, "k")).isEqualTo("v" + i);
        }
        assertThat(s3.listBuckets()).extracting(Bucket::getName)
                .filteredOn(name -> name.startsWith("burst-")).hasSize(20);
    }

    /** The launcher enables s3.auth.any-region: fixtures often sign with their own default region. */
    @Test
    void acceptsRequestsSignedForAnyRegion() throws Exception {
        awaitReady();
        AmazonS3 elsewhere = client(SECRET_KEY, "ap-south-1");
        try {
            assertThat(elsewhere.listBuckets()).extracting(Bucket::getName).contains("warehouse");
            assertThat(elsewhere.getObjectAsString("warehouse", "seed/hello.txt"))
                    .isEqualTo("hello standalone");
        } finally {
            elsewhere.shutdown();
        }
    }

    @Test
    void rejectsAWrongSecret() throws Exception {
        awaitReady();
        AmazonS3 wrong = client("not-the-secret", "us-east-1");
        try {
            assertThatThrownBy(wrong::listBuckets)
                    .isInstanceOfSatisfying(AmazonS3Exception.class,
                            e -> assertThat(e.getStatusCode()).isEqualTo(403));
        } finally {
            wrong.shutdown();
        }
    }

    private static int awaitReady() throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + standalone.s3HealthPort() + "/readyz"))
                .timeout(Duration.ofSeconds(5)).build();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        int status = -1;
        while (System.nanoTime() < deadline) {
            status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status == 200) {
                return status;
            }
            Thread.sleep(200);
        }
        return status;
    }

    private static AmazonS3 client(String secret, String signingRegion) {
        return AmazonS3ClientBuilder.standard()
                .withEndpointConfiguration(new AwsClientBuilder.EndpointConfiguration(
                        "http://127.0.0.1:" + standalone.s3Port(), signingRegion))
                .withPathStyleAccessEnabled(true)
                .withCredentials(new AWSStaticCredentialsProvider(
                        new BasicAWSCredentials(ACCESS_KEY, secret)))
                .withClientConfiguration(new ClientConfiguration().withMaxErrorRetry(0))
                .build();
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
