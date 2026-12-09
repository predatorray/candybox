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

import io.netty.handler.codec.http.FullHttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import me.predatorray.candybox.common.Clock;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.S3Key;
import me.predatorray.candybox.common.auth.S3KeyStore;

/**
 * Authenticates one S3 request: AWS Signature Version 4 in its header form
 * ({@code Authorization: AWS4-HMAC-SHA256 ...}) or presigned-URL form ({@code X-Amz-Algorithm=...}
 * query auth), else the anonymous principal (S3's {@code AllUsers}) when allowed. A request that
 * <em>carries</em> auth material but fails verification is always rejected — it never degrades to
 * anonymous.
 *
 * <p>Verification failures map to the standard S3 errors: {@code InvalidAccessKeyId},
 * {@code SignatureDoesNotMatch} (with the server-side string-to-sign in the error detail, like
 * AWS), {@code RequestTimeTooSkewed} (±15 min), {@code AccessDenied} for blocked anonymous.
 *
 * <p>Temporary credentials: a request carrying a session token ({@code x-amz-security-token}
 * header, or {@code X-Amz-Security-Token} in a presigned URL) is verified with the secret sealed
 * inside that token ({@link S3SessionTokens}) instead of a stored key. The token must open under a
 * configured key, name the request's access key id, be unexpired, and its parent long-term key must
 * still exist and map to the same principal, so deleting or re-mapping the parent key revokes every
 * session derived from it. Without session-token support every token is {@code InvalidToken}.
 */
final class S3Authenticator {

    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(15);
    /**
     * Strict ISO-8601 basic {@code yyyyMMdd'T'HHmmss'Z'}: out-of-range fields such as
     * {@code 20260230} or {@code T240000Z} are rejected rather than rolled over, so the literal
     * date prefix is the request's UTC day.
     */
    private static final DateTimeFormatter STRICT_AMZ_DATE =
            DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'")
                    .withResolverStyle(ResolverStyle.STRICT).withZone(ZoneOffset.UTC);

    private final boolean enabled;
    private final boolean allowAnonymous;
    private final S3KeyStore keys;
    private final String region;
    private final boolean anyRegion;
    private final Clock clock;
    private final S3SessionTokens sessions;

    S3Authenticator(boolean enabled, boolean allowAnonymous, S3KeyStore keys, String region,
                    Clock clock) {
        this(enabled, allowAnonymous, keys, region, false, clock, null);
    }

    /** @param sessions opens session tokens; {@code null} disables temporary credentials */
    S3Authenticator(boolean enabled, boolean allowAnonymous, S3KeyStore keys, String region,
                    Clock clock, S3SessionTokens sessions) {
        this(enabled, allowAnonymous, keys, region, false, clock, sessions);
    }

    /**
     * @param anyRegion accept a credential scope naming any region instead of only {@code region}
     *                  ({@code s3.auth.any-region}), for S3 and STS scopes alike. The signing key
     *                  is still derived from the region in the request's own scope, so the
     *                  signature must match it.
     * @param sessions  opens session tokens; {@code null} disables temporary credentials
     */
    S3Authenticator(boolean enabled, boolean allowAnonymous, S3KeyStore keys, String region,
                    boolean anyRegion, Clock clock, S3SessionTokens sessions) {
        this.enabled = enabled;
        this.allowAnonymous = allowAnonymous;
        this.keys = keys;
        this.region = region;
        this.anyRegion = anyRegion;
        this.clock = clock;
        this.sessions = sessions;
    }

    /** Whether requests are SigV4-verified (else every request is served as anonymous). */
    boolean enabled() {
        return enabled;
    }

    /** The outcome: who the caller is, plus what {@code bodyBytes} needs to verify the payload. */
    record S3Auth(Principal principal, String payloadSha256Header, byte[] signingKey,
                  String seedSignature, String amzDate, String scope) {

        static S3Auth anonymous() {
            return new S3Auth(Principal.ANONYMOUS, null, null, null, null, null);
        }

        boolean isAnonymous() {
            return principal.isAnonymous();
        }
    }

    /**
     * A verified signer: the key that verified the signature ({@code temporary} when it came from
     * a session token) and the long-term access key it ultimately derives from.
     */
    record Caller(S3Auth auth, boolean temporary, String longTermAccessKeyId,
                  String signingSecret) {

        /** Never renders the secret. */
        @Override
        public String toString() {
            return "Caller[principal=" + auth.principal() + ", temporary=" + temporary
                    + ", longTermAccessKeyId=" + longTermAccessKeyId + "]";
        }
    }

    /**
     * Authenticates an STS request: header-form SigV4 only, scoped to service {@code sts}, with the
     * body covered by the signature (a literal payload hash, or none so the received body is hashed).
     * Anonymous and presigned requests are refused.
     */
    Caller authenticateSts(FullHttpRequest request) {
        if (!enabled) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "STS requires SigV4 authentication to be enabled on this gateway");
        }
        String authorization = request.headers().get("Authorization");
        if (authorization == null) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "STS requests must be signed with an Authorization header");
        }
        Map<String, List<String>> rawQuery = SigV4.rawQueryParams(request.uri());
        String payloadSha = request.headers().get("x-amz-content-sha256");
        if (payloadSha != null && !payloadSha.isBlank()
                && !payloadSha.trim().matches("[0-9a-fA-F]{64}")) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "STS requests must sign the request body (x-amz-content-sha256)");
        }
        return verifyHeader(request, authorization, rawQuery, "sts");
    }

    S3Auth authenticate(FullHttpRequest request) {
        if (!enabled) {
            return S3Auth.anonymous();
        }
        String authorization = request.headers().get("Authorization");
        Map<String, List<String>> rawQuery = SigV4.rawQueryParams(request.uri());
        boolean presigned = rawQuery.containsKey("X-Amz-Algorithm");
        if (authorization == null && !presigned) {
            if (!allowAnonymous) {
                throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                        "Anonymous access is disabled on this gateway");
            }
            return S3Auth.anonymous();
        }
        return presigned ? verifyPresigned(request, rawQuery).auth()
                : verifyHeader(request, authorization, rawQuery, "s3").auth();
    }

    private Caller verifyHeader(FullHttpRequest request, String authorization,
                                Map<String, List<String>> rawQuery, String service) {
        if (!authorization.startsWith(SigV4.ALGORITHM)) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "Unsupported Authorization scheme (only " + SigV4.ALGORITHM + ")");
        }
        SigV4.AuthorizationHeader header;
        try {
            header = SigV4.AuthorizationHeader.parse(authorization);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, e.getMessage());
        }
        String amzDate = request.headers().get("x-amz-date");
        if (amzDate == null) {
            amzDate = request.headers().get("Date");
        }
        if (amzDate == null) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "Missing x-amz-date / Date header on a signed request");
        }
        checkSkew(amzDate);
        checkScope(header.credential(), service, amzDate, false);
        String headerToken = request.headers().get("x-amz-security-token");
        requireSignedToken(headerToken, header.signedHeaders());
        Resolved caller = resolve(header.credential().accessKeyId(), headerToken);
        S3Key key = caller.key();

        String payloadSha = request.headers().get("x-amz-content-sha256");
        String payloadHash = payloadHashForCanonicalRequest(request, payloadSha);

        Map<String, String> signedHeaderValues = new LinkedHashMap<>();
        for (String name : header.signedHeaders()) {
            signedHeaderValues.put(name, name.equals("host")
                    ? request.headers().get("Host") : request.headers().get(name));
        }
        String canonicalHash = canonicalRequestHash(request, rawQuery, signedHeaderValues,
                header.signedHeaders(), payloadHash);
        String stringToSign = SigV4.stringToSign(amzDate, header.credential().scope(),
                canonicalHash);
        byte[] signingKey = SigV4.signingKey(key.secretKey(), header.credential());
        String expected = SigV4.signature(signingKey, stringToSign);
        if (!SigV4.signatureEquals(expected, header.signature())) {
            throw signatureMismatch(stringToSign);
        }
        return caller.verified(new S3Auth(key.principal(), payloadSha, signingKey,
                header.signature(), amzDate, header.credential().scope()));
    }

    private Caller verifyPresigned(FullHttpRequest request, Map<String, List<String>> rawQuery) {
        if (!SigV4.ALGORITHM.equals(first(rawQuery, "X-Amz-Algorithm"))) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Unsupported X-Amz-Algorithm");
        }
        String credentialRaw = uriDecode(first(rawQuery, "X-Amz-Credential"));
        String amzDate = first(rawQuery, "X-Amz-Date");
        String expiresRaw = first(rawQuery, "X-Amz-Expires");
        String signedHeadersRaw = uriDecode(first(rawQuery, "X-Amz-SignedHeaders"));
        String providedSignature = first(rawQuery, "X-Amz-Signature");
        if (credentialRaw == null || amzDate == null || expiresRaw == null
                || signedHeadersRaw == null || providedSignature == null) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "Incomplete presigned-URL query parameters");
        }
        SigV4.Credential credential;
        try {
            credential = SigV4.Credential.parse(credentialRaw);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, e.getMessage());
        }
        checkScope(credential, "s3", amzDate, true);
        checkExpiry(amzDate, expiresRaw);
        String tokenParam = first(rawQuery, "X-Amz-Security-Token");
        // A query token is part of the canonical query string, so it is always signed.
        if (tokenParam == null) {
            requireSignedToken(request.headers().get("x-amz-security-token"),
                    List.of(signedHeadersRaw.toLowerCase(Locale.ROOT).split(";")));
        }
        Resolved caller = resolve(credential.accessKeyId(), tokenParam != null
                ? uriDecode(tokenParam) : request.headers().get("x-amz-security-token"));
        S3Key key = caller.key();

        // The signature itself is excluded from the canonical query string.
        Map<String, List<String>> canonicalParams = new LinkedHashMap<>(rawQuery);
        canonicalParams.remove("X-Amz-Signature");

        List<String> signedHeaders = List.of(signedHeadersRaw.toLowerCase(Locale.ROOT).split(";"));
        Map<String, String> signedHeaderValues = new LinkedHashMap<>();
        for (String name : signedHeaders) {
            signedHeaderValues.put(name, name.equals("host")
                    ? request.headers().get("Host") : request.headers().get(name));
        }
        String canonicalHash = canonicalRequestHash(request, canonicalParams, signedHeaderValues,
                signedHeaders, SigV4.UNSIGNED_PAYLOAD);
        String stringToSign = SigV4.stringToSign(amzDate, credential.scope(), canonicalHash);
        byte[] signingKey = SigV4.signingKey(key.secretKey(), credential);
        String expected = SigV4.signature(signingKey, stringToSign);
        if (!SigV4.signatureEquals(expected, providedSignature)) {
            throw signatureMismatch(stringToSign);
        }
        return caller.verified(new S3Auth(key.principal(), SigV4.UNSIGNED_PAYLOAD, signingKey,
                expected, amzDate, credential.scope()));
    }

    /** The hash that goes into the canonical request, per the x-amz-content-sha256 mode. */
    private static String payloadHashForCanonicalRequest(FullHttpRequest request,
                                                         String payloadSha) {
        if (payloadSha == null || payloadSha.isBlank()) {
            // Legacy clients may omit it; hash the body we received.
            byte[] body = new byte[request.content().readableBytes()];
            request.content().getBytes(request.content().readerIndex(), body);
            return SigV4.hex(SigV4.sha256(body));
        }
        return payloadSha.trim();
    }

    /** The signing key behind {@code accessKeyId}: stored, or sealed in {@code securityToken}. */
    private Resolved resolve(String accessKeyId, String securityToken) {
        if (securityToken == null) {
            return new Resolved(lookup(accessKeyId), false, accessKeyId);
        }
        if (sessions == null) {
            throw new S3Exception(S3ErrorCode.INVALID_TOKEN,
                    "Session tokens are not enabled on this gateway");
        }
        S3SessionTokens.Session session = sessions.open(securityToken.trim());
        if (!session.accessKeyId().equals(accessKeyId)) {
            throw new S3Exception(S3ErrorCode.INVALID_TOKEN,
                    "The provided token does not belong to the request's access key");
        }
        if (clock.currentTimeMillis() >= session.expiresAtMillis()) {
            throw new S3Exception(S3ErrorCode.EXPIRED_TOKEN, "The provided token has expired.");
        }
        // Revocation: the session lives only as long as its parent key keeps the same identity
        // and the same secret (rotating the secret in place revokes it too).
        boolean parentValid = keys.s3Key(session.parentAccessKeyId())
                .map(parent -> parent.principal().equals(session.principal())
                        && sessions.parentMatches(session, parent.secretKey()))
                .orElse(false);
        if (!parentValid) {
            throw new S3Exception(S3ErrorCode.INVALID_TOKEN,
                    "The provided token has been revoked.");
        }
        return new Resolved(new S3Key(session.accessKeyId(), session.secretKey(),
                session.principal()), true, session.parentAccessKeyId());
    }

    /** A session token sent as a header must be covered by the signature (as AWS SDKs do). */
    private static void requireSignedToken(String headerToken, List<String> signedHeaders) {
        if (headerToken != null && !signedHeaders.contains("x-amz-security-token")) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED,
                    "x-amz-security-token must be included in SignedHeaders");
        }
    }

    private record Resolved(S3Key key, boolean temporary, String longTermAccessKeyId) {
        Caller verified(S3Auth auth) {
            return new Caller(auth, temporary, longTermAccessKeyId, key.secretKey());
        }
    }

    private S3Key lookup(String accessKeyId) {
        return keys.s3Key(accessKeyId).orElseThrow(() -> new S3Exception(
                S3ErrorCode.INVALID_ACCESS_KEY_ID,
                "The AWS access key Id you provided does not exist in our records."));
    }

    /**
     * Checks the credential scope against this gateway and the request: the service, the region
     * (unless {@code s3.auth.any-region}) and the date, which must be the UTC date of the request's
     * {@code x-amz-date} / {@code X-Amz-Date} whatever the region setting (#277).
     */
    private void checkScope(SigV4.Credential credential, String service, String amzDate,
                            boolean presigned) {
        if (!service.equals(credential.service())) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Credential scope service must be '"
                    + service + "', got '" + credential.service() + "'");
        }
        checkScopeDate(credential, amzDate, presigned);
        if (credential.region().isBlank()) {
            throw new S3Exception(S3ErrorCode.AUTHORIZATION_REGION_MISMATCH,
                    "Credential scope region must not be empty");
        }
        // With any-region on, the scope's region is still part of the signing key and the
        // string-to-sign (SigV4.signingKey, credential.scope()), so it is verified, not ignored.
        if (!anyRegion && !region.equals(credential.region())) {
            throw new S3Exception(S3ErrorCode.AUTHORIZATION_REGION_MISMATCH,
                    "Credential scope region '" + credential.region()
                            + "' does not match this gateway's region '" + region + "'");
        }
    }

    private static void checkScopeDate(SigV4.Credential credential, String amzDate,
                                       boolean presigned) {
        parseAmzDate(amzDate); // well-formed and in range, so its first 8 chars are the UTC day
        String requestDate = amzDate.trim().substring(0, 8);
        if (requestDate.equals(credential.date())) {
            return;
        }
        if (presigned) {
            throw new S3Exception(S3ErrorCode.PRESIGNED_DATE_MISMATCH);
        }
        if ("sts".equals(credential.service())) {
            // STS's wording (S3Sts renders this error as SignatureDoesNotMatch).
            throw new S3Exception(S3ErrorCode.AUTHORIZATION_DATE_MISMATCH,
                    "Date in Credential scope does not match YYYYMMDD from ISO-8601 version of "
                            + "date from HTTP: '" + credential.date() + "' != '" + requestDate
                            + "', from '" + amzDate.trim() + "'.");
        }
        throw new S3Exception(S3ErrorCode.AUTHORIZATION_DATE_MISMATCH);
    }

    private void checkSkew(String amzDate) {
        Instant requestTime = parseAmzDate(amzDate);
        Instant now = Instant.ofEpochMilli(clock.currentTimeMillis());
        if (Duration.between(requestTime, now).abs().compareTo(MAX_CLOCK_SKEW) > 0) {
            throw new S3Exception(S3ErrorCode.REQUEST_TIME_TOO_SKEWED,
                    "The difference between the request time and the server's time is too large.");
        }
    }

    private void checkExpiry(String amzDate, String expiresRaw) {
        Instant signedAt = parseAmzDate(amzDate);
        long expiresSeconds;
        try {
            expiresSeconds = Long.parseLong(expiresRaw);
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Malformed X-Amz-Expires");
        }
        if (expiresSeconds < 1 || expiresSeconds > Duration.ofDays(7).toSeconds()) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST,
                    "X-Amz-Expires must be between 1 and 604800 seconds");
        }
        Instant now = Instant.ofEpochMilli(clock.currentTimeMillis());
        if (now.isAfter(signedAt.plusSeconds(expiresSeconds))) {
            throw new S3Exception(S3ErrorCode.ACCESS_DENIED, "Request has expired");
        }
    }

    private static Instant parseAmzDate(String amzDate) {
        try {
            return Instant.from(STRICT_AMZ_DATE.parse(amzDate.trim()));
        } catch (DateTimeParseException e) {
            throw new S3Exception(S3ErrorCode.INVALID_REQUEST, "Malformed x-amz-date: " + amzDate);
        }
    }

    private static S3Exception signatureMismatch(String stringToSign) {
        return new S3Exception(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH,
                "The request signature we calculated does not match the signature you provided. "
                        + "StringToSign was: '" + stringToSign.replace("\n", "\\n") + "'");
    }

    private static String first(Map<String, List<String>> params, String name) {
        List<String> values = params.get(name);
        return values == null || values.isEmpty() ? null : values.get(0);
    }

    /** Canonicalizes the wire path/query; a malformed percent-escape is a 400, not a 500. */
    private static String canonicalRequestHash(FullHttpRequest request,
                                               Map<String, List<String>> query,
                                               Map<String, String> signedHeaderValues,
                                               List<String> signedHeaders, String payloadHash) {
        try {
            return SigV4.canonicalRequestHash(request.method().name(), rawPath(request.uri()),
                    query, signedHeaderValues, signedHeaders, payloadHash);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT, e.getMessage());
        }
    }

    private static String rawPath(String uri) {
        int q = uri.indexOf('?');
        return q < 0 ? uri : uri.substring(0, q);
    }

    private static String uriDecode(String s) {
        if (s == null) {
            return null;
        }
        try {
            return java.net.URLDecoder.decode(s, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new S3Exception(S3ErrorCode.INVALID_ARGUMENT,
                    "Malformed percent-escape in presigned-URL query parameter");
        }
    }

    /**
     * Verifies the received body against the request's payload mode and returns the raw object
     * bytes: literal sha256 modes are hash-checked; {@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD} is
     * unframed with each chunk signature verified against the chain seeded by the request
     * signature; the {@code -TRAILER} variants are unframed with their {@code x-amz-checksum-*}
     * trailers validated when recognized (CRC32, CRC32C, CRC64NVME, SHA1, SHA256; any
     * payload mode, so an unsigned or anonymous chunked upload is checked too).
     */
    byte[] verifiedBody(S3Auth auth, byte[] received, String contentEncoding) {
        return verifiedPayload(auth, received, contentEncoding).payload();
    }

    /** The verified object bytes plus the {@code aws-chunked} trailers (empty when unframed). */
    record VerifiedPayload(byte[] payload, Map<String, String> trailers) {
    }

    /** {@link #verifiedBody}, also returning the already-verified trailers. */
    VerifiedPayload verifiedPayload(S3Auth auth, byte[] received, String contentEncoding) {
        String mode = auth.payloadSha256Header();
        if (auth.isAnonymous() || mode == null || SigV4.UNSIGNED_PAYLOAD.equals(mode)) {
            // No payload integrity to enforce beyond what framing requires.
            return AwsChunked.isChunked(contentEncoding, mode)
                    ? unframe(AwsChunked.decode(received)) : new VerifiedPayload(received, Map.of());
        }
        switch (mode) {
            case SigV4.STREAMING_SIGNED -> {
                AwsChunked.Decoded decoded = AwsChunked.decode(received);
                verifyChunkSignatures(auth, decoded);
                return unframe(decoded);
            }
            case SigV4.STREAMING_SIGNED_TRAILER, SigV4.STREAMING_UNSIGNED_TRAILER -> {
                return unframe(AwsChunked.decode(received));
            }
            default -> {
                VerifiedPayload body = AwsChunked.isChunked(contentEncoding, mode)
                        ? unframe(AwsChunked.decode(received)) : new VerifiedPayload(received, Map.of());
                String actual = SigV4.hex(SigV4.sha256(body.payload()));
                if (!SigV4.signatureEquals(actual, mode.toLowerCase(Locale.ROOT))) {
                    throw new S3Exception(S3ErrorCode.X_AMZ_CONTENT_SHA256_MISMATCH,
                            "The provided 'x-amz-content-sha256' header does not match what was computed.");
                }
                return body;
            }
        }
    }

    /** The unframed payload, after checking its recognized {@code x-amz-checksum-*} trailers. */
    private static VerifiedPayload unframe(AwsChunked.Decoded decoded) {
        S3Checksums.verifyTrailers(decoded.trailers(), decoded.payload());
        return new VerifiedPayload(decoded.payload(), decoded.trailers());
    }

    private void verifyChunkSignatures(S3Auth auth, AwsChunked.Decoded decoded) {
        String previous = auth.seedSignature();
        List<AwsChunked.Chunk> chunks = decoded.chunks();
        for (AwsChunked.Chunk chunk : chunks) {
            if (chunk.signature() == null) {
                throw new S3Exception(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH,
                        "Missing chunk-signature in a signed streaming payload");
            }
            String expected = SigV4.chunkSignature(auth.signingKey(), auth.amzDate(), auth.scope(),
                    previous, chunk.data());
            if (!SigV4.signatureEquals(expected, chunk.signature())) {
                throw new S3Exception(S3ErrorCode.SIGNATURE_DOES_NOT_MATCH,
                        "Chunk signature mismatch in streaming payload");
            }
            previous = chunk.signature();
        }
    }
}
