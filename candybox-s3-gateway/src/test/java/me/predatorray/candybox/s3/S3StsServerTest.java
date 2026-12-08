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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.protocol.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** STS wiring through the real gateway server and credentials file, incl. streamed uploads (#251). */
class S3StsServerTest {

    private static final int INLINE = 1000;
    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    private static Properties props(Path credentials) {
        Properties p = new Properties();
        p.setProperty("zookeeper.connect", "unused:2181");
        p.setProperty("s3.bind", "127.0.0.1:0");
        p.setProperty("s3.worker-threads", "2");
        p.setProperty("max.frame.size.bytes",
                Integer.toString(Message.INLINE_DATA_OVERHEAD_BYTES + INLINE));
        p.setProperty("s3.max-object-bytes", "100000");
        p.setProperty("s3.auth.enabled", "true");
        p.setProperty("s3.sts.enabled", "true");
        p.setProperty("auth.credentials.file", credentials.toString());
        return p;
    }

    @Test
    void sessionCredentialsSignBufferedAndStreamedUploads(@TempDir Path tmp) throws Exception {
        Path credentials = tmp.resolve("credentials.properties");
        Files.writeString(credentials, "s3.key.AKID.secret=secret\ns3.key.AKID.principal=User:alice\n"
                + "s3.sts.key.k1=" + KEY + "\n");
        FakeCandyStore store = new FakeCandyStore();
        store.createBox("big");
        store.setBoxAcl("big", new BoxAcl(Principal.user("alice"), List.of()));
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(props(credentials), Map.of()), store)) {
            server.start();
            HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            String base = "http://127.0.0.1:" + server.port();

            byte[] form = "Action=AssumeRole&Version=2011-06-15&DurationSeconds=900"
                    .getBytes(StandardCharsets.UTF_8);
            HttpResponse<String> sts = http.send(signed("POST", URI.create(base + "/"), form,
                    "AKID", "secret", null, "sts", false), HttpResponse.BodyHandlers.ofString());
            assertThat(sts.statusCode()).as(sts.body()).isEqualTo(200);
            assertThat(sts.headers().firstValue("Cache-Control")).hasValue("no-store");
            S3StsTest.Creds creds = S3StsTest.Creds.parse(sts.body());

            byte[] small = random(100);
            HttpResponse<String> put = http.send(signed("PUT", URI.create(base + "/big/small"), small,
                    creds.accessKeyId(), creds.secret(), creds.token(), "s3", true),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(put.statusCode()).as(put.body()).isEqualTo(200);
            assertThat(store.getCandy("big", "small")).isEqualTo(small);

            // Larger than one frame: the streamed path authenticates the same session credential.
            byte[] large = random(20_000);
            HttpResponse<String> streamed = http.send(signed("PUT", URI.create(base + "/big/large"),
                    large, creds.accessKeyId(), creds.secret(), creds.token(), "s3", true),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(streamed.statusCode()).as(streamed.body()).isEqualTo(200);
            assertThat(store.streamedPuts).isEqualTo(1);
            assertThat(store.getCandy("big", "large")).isEqualTo(large);

            // A streamed upload with a forged token is refused before anything is stored.
            HttpResponse<String> forged = http.send(signed("PUT", URI.create(base + "/big/forged"),
                    large, creds.accessKeyId(), creds.secret(), "x" + creds.token(), "s3", true),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(forged.statusCode()).isEqualTo(400);
            assertThat(forged.body()).contains("InvalidToken");
            assertThat(store.streamedPuts).isEqualTo(1);

            // Revocation through the credentials file (reloaded on change): drop the parent key.
            Files.writeString(credentials, "s3.sts.key.k1=" + KEY + "\n");
            Files.setLastModifiedTime(credentials, java.nio.file.attribute.FileTime.from(
                    Instant.now().plusSeconds(10)));
            Thread.sleep(1_100);
            HttpResponse<String> revoked = http.send(signed("PUT", URI.create(base + "/big/small"),
                    small, creds.accessKeyId(), creds.secret(), creds.token(), "s3", true),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(revoked.statusCode()).isEqualTo(400);
            assertThat(revoked.body()).contains("InvalidToken");
        }
    }

    @Test
    void stsNeedsAuthAndAnActiveKey(@TempDir Path tmp) throws Exception {
        Path credentials = tmp.resolve("credentials.properties");
        Files.writeString(credentials, "s3.key.AKID.secret=secret\n");
        Properties noKey = props(credentials);
        assertThatThrownBy(() -> new S3GatewayServer(S3GatewayConfig.fromProperties(noKey, Map.of()),
                new FakeCandyStore())).hasMessageContaining("active session-token key");
        Properties noAuth = props(credentials);
        noAuth.setProperty("s3.auth.enabled", "false");
        assertThatThrownBy(() -> new S3GatewayServer(S3GatewayConfig.fromProperties(noAuth, Map.of()),
                new FakeCandyStore())).hasMessageContaining("s3.auth.enabled=true");
        Files.writeString(credentials, "s3.sts.key.k1=" + KEY + "\ns3.sts.key.k2=" + KEY + "\n");
        assertThatThrownBy(() -> new S3GatewayServer(S3GatewayConfig.fromProperties(props(credentials),
                Map.of()), new FakeCandyStore())).hasMessageContaining("active session-token key");
        // A bad STS section leaves no active key (logged and counted, never echoing the value).
        Files.writeString(credentials, "s3.sts.key.k1=not*base64\n");
        assertThatThrownBy(() -> new S3GatewayServer(S3GatewayConfig.fromProperties(props(credentials),
                Map.of()), new FakeCandyStore())).hasMessageContaining("active session-token key")
                .hasMessageNotContaining("not*base64");
        Properties stsOff = props(credentials);
        stsOff.setProperty("s3.sts.enabled", "false");
        try (S3GatewayServer server = new S3GatewayServer(
                S3GatewayConfig.fromProperties(stsOff, Map.of()), new FakeCandyStore())) {
            assertThat(server.credentialLoadErrors()).isEqualTo(1);
        }
        Properties badDuration = props(credentials);
        badDuration.setProperty("s3.sts.max-duration-seconds", "600");
        assertThatThrownBy(() -> S3GatewayConfig.fromProperties(badDuration, Map.of()))
                .hasMessageContaining("s3.sts.max-duration-seconds");
    }

    private static HttpRequest signed(String method, URI uri, byte[] body, String accessKeyId,
                                      String secret, String token, String service,
                                      boolean declareHash) {
        String amzDate = SigV4.AMZ_DATE.format(Instant.now());
        String hash = SigV4.hex(SigV4.sha256(body));
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("host", uri.getRawAuthority());
        if (declareHash) {
            headers.put("x-amz-content-sha256", hash);
        }
        headers.put("x-amz-date", amzDate);
        if (token != null) {
            headers.put("x-amz-security-token", token);
        }
        List<String> names = new ArrayList<>(headers.keySet());
        SigV4.Credential credential = new SigV4.Credential(accessKeyId, amzDate.substring(0, 8),
                "us-east-1", service);
        String canonical = SigV4.canonicalRequestHash(method, uri.getRawPath(), Map.of(), headers,
                names, hash);
        String signature = SigV4.signature(SigV4.signingKey(secret, credential),
                SigV4.stringToSign(amzDate, credential.scope(), canonical));
        HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10))
                .method(method, HttpRequest.BodyPublishers.ofByteArray(body))
                .header("Authorization", SigV4.ALGORITHM + " Credential=" + accessKeyId + "/"
                        + credential.scope() + ", SignedHeaders=" + String.join(";", names)
                        + ", Signature=" + signature);
        headers.forEach((k, v) -> {
            if (!k.equals("host")) {
                b.header(k, v);
            }
        });
        return b.build();
    }

    private static byte[] random(int n) {
        byte[] b = new byte[n];
        new Random(n).nextBytes(b);
        return b;
    }
}
