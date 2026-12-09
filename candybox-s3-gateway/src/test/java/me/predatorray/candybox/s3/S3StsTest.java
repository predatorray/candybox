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

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.auth.BoxAcl;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.S3Key;
import me.predatorray.candybox.common.auth.S3KeyStore;
import me.predatorray.candybox.common.auth.SessionTokenKeys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The STS endpoint and S3 requests signed with the temporary credentials it issues (#251). */
class S3StsTest {

    private static final long NOW = 1_750_000_000_000L;
    private static final Principal ALICE = Principal.user("alice");
    private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/paimon";

    private final ManualClock clock = new ManualClock(NOW);
    private final Map<String, S3Key> stored = new ConcurrentHashMap<>();
    private final S3KeyStore keys = new S3KeyStore() {
        @Override
        public Optional<S3Key> s3Key(String accessKeyId) {
            return Optional.ofNullable(stored.get(accessKeyId));
        }

        @Override
        public SessionTokenKeys sessionTokenKeys() {
            return new SessionTokenKeys("k1", Map.of("k1", new byte[32]));
        }
    };
    private final S3SessionTokens tokens = new S3SessionTokens(keys::sessionTokenKeys);
    private final S3Authenticator authenticator =
            new S3Authenticator(true, true, keys, "us-east-1", clock, tokens);
    private final S3Sts sts = new S3Sts(authenticator, tokens, clock, 7200);
    /** {@code s3.auth.any-region=true}; configured region still us-east-1. */
    private final S3Authenticator anyRegionAuth =
            new S3Authenticator(true, true, keys, "us-east-1", true, clock, tokens);
    private final S3Sts anyRegionSts = new S3Sts(anyRegionAuth, tokens, clock, 7200);
    /** The region test requests are signed for. */
    private String signingRegion = "us-east-1";
    /** The credential-scope date test requests are signed for; null means x-amz-date's day. */
    private String scopeDate;
    private final FakeCandyStore store = new FakeCandyStore();

    @BeforeEach
    void setUp() {
        stored.put("AKIDALICE", new S3Key("AKIDALICE", "alice-secret", ALICE));
        stored.put("AKIDBOB", new S3Key("AKIDBOB", "bob-secret", Principal.user("bob")));
        store.createBox("photos");
        store.setBoxAcl("photos", new BoxAcl(ALICE, List.of()));
        store.putCandy("photos", "cat.jpg", bytes("meow"), "image/jpeg", Map.of());
    }

    @Test
    void assumeRoleIssuesCredentialsThatActAsTheCaller() {
        Response response = assumeRole("AKIDALICE", "alice-secret", "&DurationSeconds=900");
        assertThat(response.status()).isEqualTo(200);
        assertThat(response.body())
                .contains("<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">")
                .contains("<Expiration>" + Instant.ofEpochMilli(NOW + 900_000) + "</Expiration>")
                .contains("<Arn>arn:aws:sts:::assumed-role/paimon/paimon-test</Arn>");
        Creds creds = Creds.parse(response.body());
        assertThat(creds.accessKeyId()).startsWith("ASIA");

        Response get = exchange(s3Get("/photos/cat.jpg", creds));
        assertThat(get.status()).isEqualTo(200);
        assertThat(get.body()).isEqualTo("meow");
        assertThat(exchange(presignedGet("/photos/cat.jpg", creds)).status()).isEqualTo(200);
    }

    @Test
    void sessionCredentialsGrantNoMoreThanTheCaller() {
        Creds bob = Creds.parse(assumeRole("AKIDBOB", "bob-secret", "").body());
        Response denied = exchange(s3Get("/photos/cat.jpg", bob));
        assertThat(denied.status()).isEqualTo(403);
        assertThat(denied.body()).contains("<Code>AccessDenied</Code>");
    }

    @Test
    void getSessionTokenDefaultsToOneHour() {
        Response response = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken&Version=2011-06-15", "sts"));
        assertThat(response.status()).isEqualTo(200);
        assertThat(response.body()).contains("<GetSessionTokenResult>")
                .contains("<Expiration>" + Instant.ofEpochMilli(NOW + 3_600_000) + "</Expiration>")
                .doesNotContain("AssumedRoleUser");
        assertThat(exchange(s3Get("/photos/cat.jpg", Creds.parse(response.body()))).status())
                .isEqualTo(200);
    }

    @Test
    void expiredTokenIsRejected() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "&DurationSeconds=900").body());
        clock.advance(899_000);
        assertThat(exchange(s3Get("/photos/cat.jpg", creds)).status()).isEqualTo(200);
        clock.advance(1_000);
        reject(s3Get("/photos/cat.jpg", creds), 400, "ExpiredToken");
    }

    @Test
    void tokenMustMatchTheSigningKey() {
        Creds a = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        Creds b = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        // b's key and secret, but a's token.
        reject(s3Get("/photos/cat.jpg", new Creds(b.accessKeyId(), b.secret(), a.token())),
                400, "InvalidToken");
        // A wrong secret with the right token fails the signature.
        reject(s3Get("/photos/cat.jpg", new Creds(a.accessKeyId(), b.secret(), a.token())),
                403, "SignatureDoesNotMatch");
        // A forged token, or a session key without its token.
        reject(s3Get("/photos/cat.jpg", new Creds(a.accessKeyId(), a.secret(), "AAAA" + a.token())),
                400, "InvalidToken");
        reject(s3Get("/photos/cat.jpg", new Creds(a.accessKeyId(), a.secret(), null)),
                403, "InvalidAccessKeyId");
        // A long-term key with a session token attached is not the session's key.
        reject(s3Get("/photos/cat.jpg", new Creds("AKIDALICE", "alice-secret", a.token())),
                400, "InvalidToken");
    }

    @Test
    void removingOrRemappingTheParentKeyRevokesItsSessions() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        stored.put("AKIDALICE", new S3Key("AKIDALICE", "alice-secret", Principal.user("mallory")));
        reject(s3Get("/photos/cat.jpg", creds), 400, "InvalidToken");
        stored.remove("AKIDALICE");
        reject(s3Get("/photos/cat.jpg", creds), 400, "InvalidToken");
        // Restoring the same key (id, secret, principal) restores its unexpired sessions.
        stored.put("AKIDALICE", new S3Key("AKIDALICE", "alice-secret", ALICE));
        assertThat(exchange(s3Get("/photos/cat.jpg", creds)).status()).isEqualTo(200);
    }

    @Test
    void rotatingTheParentSecretInPlaceRevokesItsSessions() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        assertThat(exchange(s3Get("/photos/cat.jpg", creds)).status()).isEqualTo(200);
        stored.put("AKIDALICE", new S3Key("AKIDALICE", "rotated-secret", ALICE));
        reject(s3Get("/photos/cat.jpg", creds), 400, "InvalidToken");
        reject(presignedGet("/photos/cat.jpg", creds), 400, "InvalidToken");
        // Sessions issued from the new secret work.
        Creds fresh = Creds.parse(assumeRole("AKIDALICE", "rotated-secret", "").body());
        assertThat(exchange(s3Get("/photos/cat.jpg", fresh)).status()).isEqualTo(200);
    }

    @Test
    void aSessionTokenHeaderMustBeSigned() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        DefaultFullHttpRequest get = s3Get("/photos/cat.jpg", new Creds(creds.accessKeyId(),
                creds.secret(), null));
        get.headers().set("x-amz-security-token", creds.token());
        reject(get, 403, "AccessDenied");
        DefaultFullHttpRequest sts = stsRequest(creds.accessKeyId(), creds.secret(), null,
                "Action=GetSessionToken", "sts");
        sts.headers().set("x-amz-security-token", creds.token());
        assertStsError(sts, 403, "AccessDenied");
        // A presigned URL may carry the token as a signed header instead of a query parameter.
        DefaultFullHttpRequest presigned = presignedGet("/photos/cat.jpg", creds);
        presigned.setUri(presigned.uri().replaceAll("&X-Amz-Security-Token=[^&]*", ""));
        presigned.headers().set("x-amz-security-token", creds.token());
        reject(presigned, 403, "AccessDenied");
    }

    @Test
    void sessionCredentialsCannotCallSts() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        Response response = exchange(stsRequest(creds.accessKeyId(), creds.secret(), creds.token(),
                "Action=AssumeRole&Version=2011-06-15", "sts"));
        assertThat(response.status()).isEqualTo(403);
        assertThat(response.body()).contains("<Code>AccessDenied</Code>")
                .contains("<Type>Sender</Type>");
    }

    @ParameterizedTest
    @ValueSource(strings = {"&DurationSeconds=899", "&DurationSeconds=7201", "&DurationSeconds=x"})
    void durationOutOfBoundsIsAValidationError(String duration) {
        Response response = assumeRole("AKIDALICE", "alice-secret", duration);
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>ValidationError</Code>")
                .contains("durationSeconds");
    }

    @ParameterizedTest
    @ValueSource(strings = {"&Policy=%7B%7D", "&PolicyArns.member.1.arn=arn%3Aaws%3Aiam%3A%3Aaws%3Apolicy%2FX",
            "&SerialNumber=x&TokenCode=123456"})
    void scopingParametersAreRefusedNotIgnored(String extra) {
        Response response = assumeRole("AKIDALICE", "alice-secret", extra);
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidParameterValue</Code>");
    }

    @Test
    void unsupportedActionsAndMalformedRequests() {
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=AssumeRoleWithWebIdentity&Version=2011-06-15", "sts"), 400, "InvalidAction");
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null, "Version=2011-06-15", "sts"),
                400, "MissingAction");
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=AssumeRole&Action=GetSessionToken", "sts"), 400, "InvalidParameterCombination");
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=AssumeRole&RoleSessionName=a", "sts"), 400, "ValidationError");
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=AssumeRole&Version=2010-01-01", "sts"), 400, "InvalidParameterValue");
    }

    @Test
    void stsRequiresAnStsScopedSignedRequestCoveringTheBody() {
        // S3-scoped signatures are not accepted on the STS route (and vice versa below).
        assertStsError(stsRequest("AKIDALICE", "alice-secret", null, "Action=GetSessionToken", "s3"),
                400, "InvalidRequest");
        assertStsError(stsRequest("AKIDALICE", "wrong", null, "Action=GetSessionToken", "sts"),
                403, "SignatureDoesNotMatch");
        assertStsError(stsRequest("AKIDNOBODY", "x", null, "Action=GetSessionToken", "sts"),
                403, "InvalidClientTokenId");
        DefaultFullHttpRequest anonymous = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1,
                HttpMethod.POST, "/", Unpooled.copiedBuffer(bytes("Action=GetSessionToken")));
        assertStsError(anonymous, 403, "AccessDenied");
        // The body is covered: altering it after signing breaks the signature.
        DefaultFullHttpRequest tampered = stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken&DurationSeconds=900", "sts");
        tampered.content().setByte(tampered.content().writerIndex() - 1, '1');
        assertStsError(tampered, 403, "SignatureDoesNotMatch");
        // An unsigned payload would leave the parameters unauthenticated.
        DefaultFullHttpRequest unsigned = request(HttpMethod.POST, "/", bytes("Action=GetSessionToken"));
        unsigned.headers().set("x-amz-content-sha256", SigV4.UNSIGNED_PAYLOAD);
        sign(unsigned, "AKIDALICE", "alice-secret", "sts", SigV4.UNSIGNED_PAYLOAD);
        assertStsError(unsigned, 400, "InvalidRequest");
        // An STS-scoped signature does not authorize S3 operations.
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        DefaultFullHttpRequest get = request(HttpMethod.GET, "/photos/cat.jpg", new byte[0]);
        get.headers().set("x-amz-security-token", creds.token());
        sign(get, creds.accessKeyId(), creds.secret(), "sts", null);
        reject(get, 400, "InvalidRequest");
    }

    @Test
    void withoutSessionSupportTokensAreInvalid() {
        Creds creds = Creds.parse(assumeRole("AKIDALICE", "alice-secret", "").body());
        S3Authenticator plain = new S3Authenticator(true, true, keys, "us-east-1", clock);
        Response response = exchange(s3Get("/photos/cat.jpg", creds), plain, null);
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidToken</Code>");
        // And POST / is not an STS endpoint at all.
        Response post = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken", "s3"), plain, null);
        assertThat(post.body()).doesNotContain("Credentials");
    }

    // ---- helpers ------------------------------------------------------------------------------

    record Creds(String accessKeyId, String secret, String token) {
        static Creds parse(String xml) {
            return new Creds(field(xml, "AccessKeyId"), field(xml, "SecretAccessKey"),
                    field(xml, "SessionToken"));
        }

        private static String field(String xml, String name) {
            Matcher m = Pattern.compile("<" + name + ">([^<]*)</" + name + ">").matcher(xml);
            assertThat(m.find()).as(name + " in " + xml).isTrue();
            return m.group(1);
        }
    }

    @Test
    void stsRequestSignedForAnotherRegionIsRejectedByDefault() {
        signingRegion = "unused-region";
        Response response = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken", "sts"));
        assertThat(response.status()).as(response.body()).isEqualTo(400);
        // The STS endpoint renders it in its own error format (code mapping from #273).
        assertThat(response.body()).contains("<ErrorResponse")
                .contains("Credential scope region 'unused-region' does not match");
    }

    @Test
    void anyRegionAcceptsStsAndSessionRequestsSignedForTheirScopeRegion() {
        signingRegion = "unused-region";
        Response issued = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=AssumeRole&Version=2011-06-15&RoleArn="
                        + URLEncoder.encode(ROLE_ARN, StandardCharsets.UTF_8)
                        + "&RoleSessionName=paimon-test", "sts"), anyRegionAuth, anyRegionSts);
        assertThat(issued.status()).as(issued.body()).isEqualTo(200);
        Creds creds = Creds.parse(issued.body());

        // Session-token (x-amz-security-token) S3 requests signed for yet another region.
        signingRegion = "us-east-2";
        Response get = exchange(s3Get("/photos/cat.jpg", creds), anyRegionAuth, anyRegionSts);
        assertThat(get.status()).as(get.body()).isEqualTo(200);
        assertThat(get.body()).isEqualTo("meow");
        assertThat(exchange(presignedGet("/photos/cat.jpg", creds), anyRegionAuth, anyRegionSts)
                .status()).isEqualTo(200);
        // The strict default still rejects them.
        reject(s3Get("/photos/cat.jpg", creds), 400, "AuthorizationHeaderMalformed");
        // A wrong session secret still fails the signature.
        Response forged = exchange(s3Get("/photos/cat.jpg",
                new Creds(creds.accessKeyId(), "wrong-secret", creds.token())), anyRegionAuth,
                anyRegionSts);
        assertThat(forged.status()).isEqualTo(403);
        assertThat(forged.body()).contains("<Code>SignatureDoesNotMatch</Code>");
    }

    @Test
    void anyRegionStillRequiresTheStsServiceOnTheStsEndpoint() {
        signingRegion = "unused-region";
        Response response = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken", "s3"), anyRegionAuth, anyRegionSts);
        assertThat(response.status()).as(response.body()).isEqualTo(400);
        assertThat(response.body()).contains("<Code>InvalidRequest</Code>")
                .contains("Credential scope service must be 'sts'");
        Response wrongSecret = exchange(stsRequest("AKIDALICE", "wrong", null,
                "Action=GetSessionToken", "sts"), anyRegionAuth, anyRegionSts);
        assertThat(wrongSecret.status()).isEqualTo(403);
        assertThat(wrongSecret.body()).contains("<Code>SignatureDoesNotMatch</Code>");
    }

    @Test
    void scopeDateMustMatchTheRequestDateForStsAndSessionRequests() {
        Creds creds = Creds.parse(exchange(stsRequest("AKIDALICE", "alice-secret", null,
                "Action=GetSessionToken", "sts")).body());
        scopeDate = "20250614"; // x-amz-date is 2025-06-15; signatures stay valid for this scope
        for (S3Authenticator auth : List.of(authenticator, anyRegionAuth)) {
            S3Sts endpoint = auth == authenticator ? sts : anyRegionSts;
            Response stsResponse = exchange(stsRequest("AKIDALICE", "alice-secret", null,
                    "Action=GetSessionToken", "sts"), auth, endpoint);
            assertThat(stsResponse.status()).as(stsResponse.body()).isEqualTo(400);
            assertThat(stsResponse.body()).contains("<ErrorResponse")
                    .contains("<Code>SignatureDoesNotMatch</Code>")
                    .contains("Date in Credential scope does not match YYYYMMDD from ISO-8601 "
                            + "version of date from HTTP: '20250614' != '20250615'");
            Response get = exchange(s3Get("/photos/cat.jpg", creds), auth, endpoint);
            assertThat(get.status()).as(get.body()).isEqualTo(400);
            assertThat(get.body()).contains("<Code>AuthorizationHeaderMalformed</Code>")
                    .contains("Invalid credential date");
            Response presigned = exchange(presignedGet("/photos/cat.jpg", creds), auth, endpoint);
            assertThat(presigned.status()).as(presigned.body()).isEqualTo(400);
            assertThat(presigned.body()).contains("<Code>AuthorizationQueryParametersError</Code>")
                    .contains("Invalid credential date");
        }
        scopeDate = null;
        assertThat(exchange(s3Get("/photos/cat.jpg", creds)).status()).isEqualTo(200);
    }

    private Response assumeRole(String accessKeyId, String secret, String extra) {
        return exchange(stsRequest(accessKeyId, secret, null,
                "Action=AssumeRole&Version=2011-06-15&RoleArn="
                        + URLEncoder.encode(ROLE_ARN, StandardCharsets.UTF_8)
                        + "&RoleSessionName=paimon-test" + extra, "sts"));
    }

    private DefaultFullHttpRequest stsRequest(String accessKeyId, String secret, String token,
                                              String form, String service) {
        DefaultFullHttpRequest request = request(HttpMethod.POST, "/", bytes(form));
        request.headers().set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8");
        if (token != null) {
            request.headers().set("x-amz-security-token", token);
        }
        // Like the AWS SDK for STS: no x-amz-content-sha256, the body hash is signed.
        sign(request, accessKeyId, secret, service, null);
        return request;
    }

    private DefaultFullHttpRequest s3Get(String path, Creds creds) {
        DefaultFullHttpRequest request = request(HttpMethod.GET, path, new byte[0]);
        request.headers().set("x-amz-content-sha256", SigV4.hex(SigV4.sha256(new byte[0])));
        if (creds.token() != null) {
            request.headers().set("x-amz-security-token", creds.token());
        }
        sign(request, creds.accessKeyId(), creds.secret(), "s3", null);
        return request;
    }

    private DefaultFullHttpRequest presignedGet(String path, Creds creds) {
        DefaultFullHttpRequest request = request(HttpMethod.GET, path, new byte[0]);
        String date = date();
        SigV4.Credential credential = new SigV4.Credential(creds.accessKeyId(),
                scopeDate != null ? scopeDate : date.substring(0, 8), signingRegion, "s3");
        String query = "X-Amz-Algorithm=" + SigV4.ALGORITHM + "&X-Amz-Credential="
                + (creds.accessKeyId() + "/" + credential.scope()).replace("/", "%2F")
                + "&X-Amz-Date=" + date + "&X-Amz-Expires=300"
                + "&X-Amz-Security-Token=" + URLEncoder.encode(creds.token(), StandardCharsets.UTF_8)
                + "&X-Amz-SignedHeaders=host";
        String canonical = SigV4.canonicalRequestHash("GET", path,
                SigV4.rawQueryParams(path + "?" + query),
                Map.of("host", request.headers().get("Host")), List.of("host"), SigV4.UNSIGNED_PAYLOAD);
        String signature = SigV4.signature(SigV4.signingKey(creds.secret(), credential),
                SigV4.stringToSign(date, credential.scope(), canonical));
        request.setUri(path + "?" + query + "&X-Amz-Signature=" + signature);
        return request;
    }

    private DefaultFullHttpRequest request(HttpMethod method, String uri, byte[] body) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, method, uri,
                Unpooled.buffer().writeBytes(body));
        request.headers().set("Host", "127.0.0.1:9711");
        request.headers().set("x-amz-date", date());
        return request;
    }

    private String date() {
        return SigV4.AMZ_DATE.format(Instant.ofEpochMilli(clock.currentTimeMillis()));
    }

    /** Signs every present header among host, content-type, x-amz-*. */
    private void sign(DefaultFullHttpRequest request, String accessKeyId, String secret,
                      String service, String payloadOverride) {
        String date = request.headers().get("x-amz-date");
        String payloadHash = payloadOverride != null ? payloadOverride
                : request.headers().get("x-amz-content-sha256");
        if (payloadHash == null) {
            byte[] body = new byte[request.content().readableBytes()];
            request.content().getBytes(request.content().readerIndex(), body);
            payloadHash = SigV4.hex(SigV4.sha256(body));
        }
        List<String> names = new ArrayList<>();
        for (String name : List.of("content-type", "host", "x-amz-content-sha256", "x-amz-date",
                "x-amz-security-token")) {
            if (request.headers().contains(name)) {
                names.add(name);
            }
        }
        Map<String, String> headers = new LinkedHashMap<>();
        names.forEach(name -> headers.put(name, request.headers().get(name)));
        SigV4.Credential credential = new SigV4.Credential(accessKeyId,
                scopeDate != null ? scopeDate : date.substring(0, 8), signingRegion, service);
        String path = request.uri().split("\\?", 2)[0];
        String canonical = SigV4.canonicalRequestHash(request.method().name(), path,
                SigV4.rawQueryParams(request.uri()), headers, names, payloadHash);
        String signature = SigV4.signature(SigV4.signingKey(secret, credential),
                SigV4.stringToSign(date, credential.scope(), canonical));
        request.headers().set("Authorization", SigV4.ALGORITHM + " Credential=" + accessKeyId
                + "/" + credential.scope() + ", SignedHeaders=" + String.join(";", names)
                + ", Signature=" + signature);
    }

    private void reject(DefaultFullHttpRequest request, int status, String code) {
        Response response = exchange(request);
        assertThat(response.status()).as(response.body()).isEqualTo(status);
        assertThat(response.body()).contains("<Code>" + code + "</Code>");
    }

    private void assertStsError(DefaultFullHttpRequest request, int status, String code) {
        Response response = exchange(request);
        assertThat(response.status()).as(response.body()).isEqualTo(status);
        assertThat(response.body()).contains("<ErrorResponse")
                .contains("<Code>" + code + "</Code>");
    }

    private Response exchange(DefaultFullHttpRequest request) {
        return exchange(request, authenticator, sts);
    }

    private Response exchange(DefaultFullHttpRequest request, S3Authenticator auth, S3Sts endpoint) {
        Properties properties = new Properties();
        properties.setProperty("zookeeper.connect", "unused:2181");
        S3GatewayConfig config = S3GatewayConfig.fromProperties(properties, Map.of());
        EmbeddedChannel channel = new EmbeddedChannel(new S3Handler(store, config, auth,
                new S3AccessControl(true, store), endpoint));
        try {
            channel.writeInbound(request);
            FullHttpResponse response = channel.readOutbound();
            try {
                return new Response(response.status().code(),
                        response.content().toString(StandardCharsets.UTF_8));
            } finally {
                response.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    record Response(int status, String body) {
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
