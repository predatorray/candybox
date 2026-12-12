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
import java.io.StringWriter;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamWriter;
import me.predatorray.candybox.common.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A minimal AWS STS endpoint served on the S3 port ({@code POST /} with a form-encoded body), as
 * MinIO does: {@code AssumeRole} and {@code GetSessionToken} issue temporary credentials
 * (access key id, secret key, session token, expiration) for the <em>calling</em> identity.
 *
 * <p>Scope and safety rules:
 * <ul>
 *   <li>The request must be SigV4 header-signed with credential scope service {@code sts} by a
 *       long-term key; anonymous, presigned and session-credential callers are refused (no role
 *       chaining, so a session can never outlive or extend itself).</li>
 *   <li>The issued credentials carry exactly the caller's principal. {@code RoleArn} and
 *       {@code RoleSessionName} are validated and echoed but grant nothing; there are no role
 *       mappings.</li>
 *   <li>Session policies ({@code Policy}, {@code PolicyArns}) and MFA ({@code SerialNumber},
 *       {@code TokenCode}) are rejected rather than ignored, so a caller never receives broader
 *       credentials than it asked for.</li>
 *   <li>{@code DurationSeconds} must lie in [900, {@code s3.sts.max-duration-seconds}].</li>
 * </ul>
 */
final class S3Sts {

    private static final Logger LOG = LoggerFactory.getLogger(S3Sts.class);

    static final String NS = "https://sts.amazonaws.com/doc/2011-06-15/";
    static final String VERSION = "2011-06-15";
    static final int MIN_DURATION_SECONDS = 900;
    static final int DEFAULT_DURATION_SECONDS = 3600;
    /** STS request bodies are small; anything larger is refused before parsing. */
    static final int MAX_BODY_BYTES = 64 * 1024;

    private static final Pattern SESSION_NAME = Pattern.compile("[\\w+=,.@-]{2,64}");
    private static final XMLOutputFactory OUTPUT_FACTORY = XMLOutputFactory.newFactory();
    private static final DateTimeFormatter EXPIRATION = DateTimeFormatter.ISO_INSTANT;

    private final S3Authenticator authenticator;
    private final S3SessionTokens tokens;
    private final Clock clock;
    private final int maxDurationSeconds;

    S3Sts(S3Authenticator authenticator, S3SessionTokens tokens, Clock clock,
          int maxDurationSeconds) {
        if (maxDurationSeconds < MIN_DURATION_SECONDS) {
            throw new IllegalArgumentException(
                    "s3.sts.max-duration-seconds must be >= " + MIN_DURATION_SECONDS);
        }
        this.authenticator = authenticator;
        this.tokens = tokens;
        this.clock = clock;
        this.maxDurationSeconds = maxDurationSeconds;
    }

    /** An STS response: HTTP status and XML body. */
    record Response(int status, String xml) {
    }

    /** Whether a request targets this endpoint: {@code POST} to the service root. */
    static boolean isStsRequest(String method, String bucket) {
        return "POST".equals(method) && bucket == null;
    }

    Response handle(FullHttpRequest request, String requestId) {
        try {
            return serve(request, requestId);
        } catch (StsException e) {
            return error(e.status, e.code, e.getMessage(), requestId);
        } catch (S3Exception e) {
            return error(e.error().httpStatus(), stsCode(e.error()), e.getMessage(), requestId);
        }
    }

    private Response serve(FullHttpRequest request, String requestId) {
        if (request.content().readableBytes() > MAX_BODY_BYTES) {
            throw new StsException(400, "ValidationError", "The STS request body is too large");
        }
        S3Authenticator.Caller caller = authenticator.authenticateSts(request);
        byte[] received = new byte[request.content().readableBytes()];
        request.content().getBytes(request.content().readerIndex(), received);
        // Checks the body against a declared x-amz-content-sha256 (otherwise its hash was signed).
        byte[] body = authenticator.verifiedBody(caller.auth(), received, null);
        if (request.uri().indexOf('?') >= 0) {
            throw new StsException(400, "InvalidParameterCombination",
                    "STS parameters must be sent in the form-encoded request body");
        }
        Map<String, String> params = parseForm(new String(body, StandardCharsets.UTF_8));
        String action = params.get("Action");
        if (action == null) {
            throw new StsException(400, "MissingAction", "Missing Action parameter");
        }
        String version = params.get("Version");
        if (version != null && !VERSION.equals(version)) {
            throw new StsException(400, "InvalidParameterValue",
                    "Unsupported STS API version: " + version);
        }
        if (!"AssumeRole".equals(action) && !"GetSessionToken".equals(action)) {
            throw new StsException(400, "InvalidAction",
                    "Could not find operation " + action + " for version " + VERSION);
        }
        if (caller.temporary()) {
            throw new StsException(403, "AccessDenied",
                    "Temporary credentials cannot be used to call " + action);
        }
        for (String name : params.keySet()) {
            if (name.equals("Policy") || name.startsWith("PolicyArns.")
                    || name.equals("SerialNumber") || name.equals("TokenCode")) {
                throw new StsException(400, "InvalidParameterValue", "Parameter " + name
                        + " is not supported: session credentials always carry the caller's"
                        + " own permissions");
            }
        }
        int duration = duration(params.get("DurationSeconds"));
        String roleArn = params.get("RoleArn");
        String sessionName = params.get("RoleSessionName");
        if ("AssumeRole".equals(action)) {
            if (roleArn != null && (roleArn.length() < 20 || roleArn.length() > 2048)) {
                throw validation("roleArn", "Member must have length between 20 and 2048");
            }
            if (sessionName != null && !SESSION_NAME.matcher(sessionName).matches()) {
                throw validation("roleSessionName",
                        "Member must satisfy regular expression pattern: [\\w+=,.@-]{2,64}");
            }
        }

        if (!tokens.canIssue()) {
            throw new StsException(500, "InternalFailure",
                    "No active session-token key is configured on this gateway");
        }
        long now = clock.currentTimeMillis();
        long expires = now + duration * 1000L;
        S3SessionTokens.Session session = tokens.newSession(caller.auth().principal(),
                caller.longTermAccessKeyId(), caller.signingSecret(), now, expires);
        String token = tokens.seal(session);
        LOG.info("STS {} issued {} for {} (parent key {}, expires {})", action,
                session.accessKeyId(), session.principal(), session.parentAccessKeyId(),
                Instant.ofEpochMilli(expires));
        return new Response(200, success(action, session, token, roleArn, sessionName,
                requestId));
    }

    private int duration(String raw) {
        if (raw == null) {
            return Math.min(DEFAULT_DURATION_SECONDS, maxDurationSeconds);
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw validation("durationSeconds", "Member must be an integer");
        }
        if (value < MIN_DURATION_SECONDS) {
            throw validation("durationSeconds",
                    "Member must have value greater than or equal to " + MIN_DURATION_SECONDS);
        }
        if (value > maxDurationSeconds) {
            throw validation("durationSeconds",
                    "Member must have value less than or equal to " + maxDurationSeconds);
        }
        return (int) value;
    }

    private static StsException validation(String member, String constraint) {
        return new StsException(400, "ValidationError", "1 validation error detected: Value at '"
                + member + "' failed to satisfy constraint: " + constraint);
    }

    /** Decodes an {@code application/x-www-form-urlencoded} body; a repeated name is an error. */
    static Map<String, String> parseForm(String body) {
        Map<String, String> params = new LinkedHashMap<>();
        if (body.isEmpty()) {
            return params;
        }
        for (String pair : body.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String name;
            String value;
            try {
                name = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq),
                        StandardCharsets.UTF_8);
                value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1),
                        StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                throw new StsException(400, "MalformedQueryString",
                        "Malformed percent-escape in the request body");
            }
            if (params.putIfAbsent(name, value) != null) {
                throw new StsException(400, "InvalidParameterCombination",
                        "Parameter " + name + " is repeated");
            }
        }
        return params;
    }

    /** S3 authentication errors renamed to their STS equivalents where they differ. */
    private static String stsCode(S3ErrorCode error) {
        return switch (error) {
            case INVALID_ACCESS_KEY_ID -> "InvalidClientTokenId";
            case INVALID_TOKEN -> "InvalidClientTokenId";
            case EXPIRED_TOKEN -> "ExpiredTokenException";
            case AUTHORIZATION_REGION_MISMATCH, AUTHORIZATION_DATE_MISMATCH -> "SignatureDoesNotMatch";
            case INTERNAL_ERROR -> "InternalFailure";
            default -> error.code();
        };
    }

    private static String success(String action, S3SessionTokens.Session session, String token,
                                  String roleArn, String sessionName, String requestId) {
        return doc(w -> {
            w.writeStartElement(action + "Response");
            w.writeDefaultNamespace(NS);
            w.writeStartElement(action + "Result");
            w.writeStartElement("Credentials");
            el(w, "AccessKeyId", session.accessKeyId());
            el(w, "SecretAccessKey", session.secretKey());
            el(w, "SessionToken", token);
            el(w, "Expiration", EXPIRATION.format(
                    Instant.ofEpochMilli(session.expiresAtMillis()).truncatedTo(ChronoUnit.SECONDS)));
            w.writeEndElement();
            if ("AssumeRole".equals(action)) {
                String name = sessionName == null ? "candybox" : sessionName;
                String role = roleArn == null ? session.principal().name()
                        : roleArn.substring(roleArn.lastIndexOf('/') + 1);
                w.writeStartElement("AssumedRoleUser");
                el(w, "AssumedRoleId", session.accessKeyId() + ":" + name);
                el(w, "Arn", "arn:aws:sts:::assumed-role/" + role + "/" + name);
                w.writeEndElement();
            }
            w.writeEndElement();
            w.writeStartElement("ResponseMetadata");
            el(w, "RequestId", requestId);
            w.writeEndElement();
            w.writeEndElement();
        });
    }

    private static Response error(int status, String code, String message, String requestId) {
        String xml = doc(w -> {
            w.writeStartElement("ErrorResponse");
            w.writeDefaultNamespace(NS);
            w.writeStartElement("Error");
            el(w, "Type", status >= 500 ? "Receiver" : "Sender");
            el(w, "Code", code);
            el(w, "Message", message);
            w.writeEndElement();
            el(w, "RequestId", requestId);
            w.writeEndElement();
        });
        return new Response(status, xml);
    }

    private static void el(XMLStreamWriter w, String name, String text) throws XMLStreamException {
        w.writeStartElement(name);
        if (text != null) {
            w.writeCharacters(text);
        }
        w.writeEndElement();
    }

    @FunctionalInterface
    private interface Body {
        void write(XMLStreamWriter w) throws XMLStreamException;
    }

    private static String doc(Body body) {
        StringWriter out = new StringWriter();
        try {
            XMLStreamWriter w = OUTPUT_FACTORY.createXMLStreamWriter(out);
            w.writeStartDocument("UTF-8", "1.0");
            body.write(w);
            w.writeEndDocument();
            w.close();
        } catch (XMLStreamException e) {
            throw new IllegalStateException("Failed to render STS XML", e);
        }
        return out.toString();
    }

    /** An STS-specific error ({@code <ErrorResponse>}), outside the S3 error code set. */
    static final class StsException extends RuntimeException {
        private final int status;
        private final String code;

        StsException(int status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }
    }
}
