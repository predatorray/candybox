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

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.function.Supplier;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.SessionTokenKeys;
import me.predatorray.candybox.common.serial.BinaryReader;
import me.predatorray.candybox.common.serial.BinaryWriter;

/**
 * Self-contained, sealed S3 session tokens: the temporary credential (access key id, secret key,
 * principal, parent access key and expiry) is encrypted and authenticated with AES-256-GCM under a
 * cluster key from {@link SessionTokenKeys}. Any gateway replica holding the same keys can open a
 * token, so no per-session state is stored anywhere; a token cannot be forged or altered without the
 * key, and its secret is only readable by the gateways.
 *
 * <p>Wire form (base64url, no padding):
 * {@code version(1) | varint keyIdLength | keyId | nonce(12) | ciphertext+tag}, with the bytes
 * before the nonce bound as AEAD associated data. The plaintext is itself versioned:
 * {@code version(2) | accessKeyId | secretKey | principalType | principalName | parentAccessKeyId |
 * parentSecretFingerprint | issuedAtMillis | expiresAtMillis}. The AES key is
 * {@code HMAC-SHA256(rawKey, "candybox-s3-session-token-v1")}, so raw keys of any length
 * {@code >= 32} bytes work. The parent fingerprint is the first 16 bytes of
 * {@code HMAC-SHA256(HMAC-SHA256(rawKey, "candybox-s3-session-parent-v1"), parentSecret)}: it lets
 * the verifier notice that the parent key's secret was rotated in place, without the token
 * carrying anything derived from that secret outside the ciphertext. Plaintext version 1 was never
 * released and is rejected, because it has no fingerprint.
 *
 * <p>Nonces are 96 random bits per token, so one sealing key must not seal more than about
 * 2<sup>32</sup> tokens (the GCM random-nonce bound); rotate the active key well before that, for
 * example periodically.
 *
 * <p>Expiry is not checked here (the caller owns the clock); revocation through the parent key
 * (existence, principal and secret fingerprint) is checked by {@link S3Authenticator}.
 */
final class S3SessionTokens {

    static final int FORMAT_VERSION = 1;
    static final int PLAINTEXT_VERSION = 2;
    /** Tokens longer than this are rejected before any decoding. */
    static final int MAX_TOKEN_CHARS = 4096;

    private static final byte[] KDF_LABEL =
            "candybox-s3-session-token-v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PARENT_LABEL =
            "candybox-s3-session-parent-v1".getBytes(StandardCharsets.UTF_8);
    private static final int FINGERPRINT_BYTES = 16;
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final char[] KEY_ID_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567".toCharArray();

    private final Supplier<SessionTokenKeys> keys;
    private final SecureRandom random;

    S3SessionTokens(Supplier<SessionTokenKeys> keys) {
        this(keys, new SecureRandom());
    }

    S3SessionTokens(Supplier<SessionTokenKeys> keys, SecureRandom random) {
        this.keys = keys;
        this.random = random;
    }

    /**
     * One temporary credential. {@code keyId} is the sealing key; {@code parentFingerprint} (hex)
     * binds the parent key's secret. {@link #toString()} never renders the secret.
     */
    record Session(String keyId, String accessKeyId, String secretKey, Principal principal,
                   String parentAccessKeyId, String parentFingerprint, long issuedAtMillis,
                   long expiresAtMillis) {

        @Override
        public String toString() {
            return "Session[accessKeyId=" + accessKeyId + ", principal=" + principal
                    + ", parent=" + parentAccessKeyId + ", expiresAt=" + expiresAtMillis + "]";
        }
    }

    /** Whether new tokens can be issued (an active key is configured). */
    boolean canIssue() {
        return keys.get().activeKeyId() != null;
    }

    /**
     * A fresh credential for {@code principal}, derived from the long-term key
     * {@code parentAccessKeyId} whose current secret is {@code parentSecret}; it will be sealed
     * under the currently active key.
     */
    Session newSession(Principal principal, String parentAccessKeyId, String parentSecret,
                       long issuedAtMillis, long expiresAtMillis) {
        SessionTokenKeys current = keys.get();
        String keyId = current.activeKeyId();
        if (keyId == null) {
            throw new IllegalStateException("No active session-token key is configured");
        }
        StringBuilder id = new StringBuilder("ASIA");
        for (int i = 0; i < 16; i++) {
            id.append(KEY_ID_ALPHABET[random.nextInt(KEY_ID_ALPHABET.length)]);
        }
        byte[] secret = new byte[30];
        random.nextBytes(secret);
        String fingerprint = fingerprint(current.key(keyId).orElseThrow(), parentSecret);
        return new Session(keyId, id.toString(), Base64.getEncoder().encodeToString(secret),
                principal, parentAccessKeyId, fingerprint, issuedAtMillis, expiresAtMillis);
    }

    /**
     * Whether {@code parentSecret} is the secret {@code session} was issued from, compared in
     * constant time. False when the session's sealing key is no longer configured.
     */
    boolean parentMatches(Session session, String parentSecret) {
        return keys.get().key(session.keyId())
                .map(key -> java.security.MessageDigest.isEqual(
                        fingerprint(key, parentSecret).getBytes(StandardCharsets.US_ASCII),
                        session.parentFingerprint().getBytes(StandardCharsets.US_ASCII)))
                .orElse(false);
    }

    /** Seals {@code session} under the key it was created for. */
    String seal(Session session) {
        SessionTokenKeys current = keys.get();
        String keyId = session.keyId();
        if (current.key(keyId).isEmpty()) {
            throw new IllegalStateException("Session-token key '" + keyId + "' is not configured");
        }
        byte[] header = header(keyId);
        byte[] nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        byte[] plaintext = new BinaryWriter()
                .writeByte(PLAINTEXT_VERSION)
                .writeString(session.accessKeyId())
                .writeString(session.secretKey())
                .writeString(session.principal().type())
                .writeString(session.principal().name())
                .writeString(session.parentAccessKeyId())
                .writeBytes(java.util.HexFormat.of().parseHex(session.parentFingerprint()))
                .writeLong(session.issuedAtMillis())
                .writeLong(session.expiresAtMillis())
                .toByteArray();
        byte[] sealed;
        try {
            Cipher cipher = cipher(Cipher.ENCRYPT_MODE, current.key(keyId).orElseThrow(), nonce);
            cipher.updateAAD(header);
            sealed = cipher.doFinal(plaintext);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to seal a session token", e);
        }
        byte[] out = new byte[header.length + NONCE_BYTES + sealed.length];
        System.arraycopy(header, 0, out, 0, header.length);
        System.arraycopy(nonce, 0, out, header.length, NONCE_BYTES);
        System.arraycopy(sealed, 0, out, header.length + NONCE_BYTES, sealed.length);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(out);
    }

    /**
     * Opens and authenticates {@code token}. Anything that is not a well-formed token sealed under a
     * currently configured key is {@code InvalidToken}; the error never echoes the token.
     */
    Session open(String token) {
        if (token.isEmpty() || token.length() > MAX_TOKEN_CHARS) {
            throw invalid();
        }
        byte[] raw;
        try {
            raw = Base64.getUrlDecoder().decode(token);
        } catch (IllegalArgumentException e) {
            throw invalid();
        }
        try {
            BinaryReader reader = new BinaryReader(raw);
            if (reader.readByte() != FORMAT_VERSION) {
                throw invalid();
            }
            String keyId = reader.readString();
            int headerLength = raw.length - reader.remaining();
            if (reader.remaining() < NONCE_BYTES + TAG_BITS / 8) {
                throw invalid();
            }
            byte[] key = keys.get().key(keyId).orElseThrow(S3SessionTokens::invalid);
            byte[] nonce = new byte[NONCE_BYTES];
            System.arraycopy(raw, headerLength, nonce, 0, NONCE_BYTES);
            Cipher cipher = cipher(Cipher.DECRYPT_MODE, key, nonce);
            cipher.updateAAD(raw, 0, headerLength);
            byte[] plaintext = cipher.doFinal(raw, headerLength + NONCE_BYTES,
                    raw.length - headerLength - NONCE_BYTES);
            BinaryReader body = new BinaryReader(plaintext);
            if (body.readByte() != PLAINTEXT_VERSION) {
                throw invalid();
            }
            String accessKeyId = body.readString();
            String secretKey = body.readString();
            Principal principal = new Principal(body.readString(), body.readString());
            String parent = body.readString();
            byte[] fingerprint = body.readBytes();
            if (fingerprint.length != FINGERPRINT_BYTES) {
                throw invalid();
            }
            Session session = new Session(keyId, accessKeyId, secretKey, principal, parent,
                    java.util.HexFormat.of().formatHex(fingerprint), body.readLong(),
                    body.readLong());
            if (body.hasRemaining()) {
                throw invalid();
            }
            return session;
        } catch (S3Exception e) {
            throw e;
        } catch (GeneralSecurityException | RuntimeException e) {
            // Tampered, truncated, sealed under an unknown/removed key, or malformed.
            throw invalid();
        }
    }

    private static String fingerprint(byte[] rawKey, String parentSecret) {
        try {
            Mac kdf = Mac.getInstance("HmacSHA256");
            kdf.init(new SecretKeySpec(rawKey, "HmacSHA256"));
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(kdf.doFinal(PARENT_LABEL), "HmacSHA256"));
            byte[] full = mac.doFinal(parentSecret.getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(full, 0, FINGERPRINT_BYTES);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static byte[] header(String keyId) {
        return new BinaryWriter().writeByte(FORMAT_VERSION).writeString(keyId).toByteArray();
    }

    private static Cipher cipher(int mode, byte[] rawKey, byte[] nonce)
            throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(rawKey, "HmacSHA256"));
        byte[] aesKey = mac.doFinal(KDF_LABEL);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(TAG_BITS, nonce));
        return cipher;
    }

    private static S3Exception invalid() {
        return new S3Exception(S3ErrorCode.INVALID_TOKEN,
                "The provided token is malformed or otherwise invalid.");
    }
}
