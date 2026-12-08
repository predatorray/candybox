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

import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.SessionTokenKeys;
import org.junit.jupiter.api.Test;

class S3SessionTokensTest {

    private static final byte[] K1 = key(1);
    private static final byte[] K2 = key(2);

    private final AtomicReference<SessionTokenKeys> keys =
            new AtomicReference<>(new SessionTokenKeys("k1", Map.of("k1", K1)));
    private final S3SessionTokens tokens = new S3SessionTokens(keys::get);

    @Test
    void sealedTokenRoundTripsWithoutExposingTheSecret() {
        S3SessionTokens.Session session = tokens.newSession(Principal.user("alice"), "AKIDALICE",
                "parent-secret", 1_000L, 901_000L);
        assertThat(session.accessKeyId()).startsWith("ASIA").hasSize(20);
        assertThat(session.secretKey()).hasSize(40);
        String token = tokens.seal(session);
        assertThat(token).doesNotContain(session.secretKey()).doesNotContain("alice");
        assertThat(session.toString()).doesNotContain(session.secretKey());
        assertThat(tokens.open(token)).isEqualTo(session);
        // Fresh randomness: a second session has a distinct key, secret and token.
        S3SessionTokens.Session other = tokens.newSession(Principal.user("alice"), "AKIDALICE",
                "parent-secret", 1_000L, 901_000L);
        assertThat(other.accessKeyId()).isNotEqualTo(session.accessKeyId());
        assertThat(other.secretKey()).isNotEqualTo(session.secretKey());
        assertThat(tokens.seal(session)).isNotEqualTo(token);
    }

    @Test
    void everyAlteredByteIsRejected() {
        String token = tokens.seal(session("alice"));
        byte[] raw = Base64.getUrlDecoder().decode(token);
        for (int i = 0; i < raw.length; i++) {
            byte[] tampered = raw.clone();
            tampered[i] ^= 0x01;
            String altered = Base64.getUrlEncoder().withoutPadding().encodeToString(tampered);
            assertInvalid(altered);
        }
        assertInvalid(token.substring(0, token.length() - 4));
    }

    @Test
    void malformedTokensAreInvalidNotErrors() {
        for (String bad : new String[] {"", "!!!", "AA", "x".repeat(S3SessionTokens.MAX_TOKEN_CHARS + 1),
                Base64.getUrlEncoder().encodeToString(new byte[] {1, 2, 'k', '1'})}) {
            assertInvalid(bad);
        }
    }

    @Test
    void rotationKeepsOldKeysOpeningUntilRemoved() {
        String old = tokens.seal(session("alice"));
        Map<String, byte[]> both = new LinkedHashMap<>();
        both.put("k1", K1);
        both.put("k2", K2);
        keys.set(new SessionTokenKeys("k2", both));
        String fresh = tokens.seal(session("alice"));
        assertThat(tokens.open(old).principal()).isEqualTo(Principal.user("alice"));
        assertThat(tokens.open(fresh).principal()).isEqualTo(Principal.user("alice"));
        keys.set(new SessionTokenKeys("k2", Map.of("k2", K2)));
        assertInvalid(old);
        assertThat(tokens.open(fresh).parentAccessKeyId()).isEqualTo("AKID");
        // Same key id, different key material: old tokens no longer authenticate.
        keys.set(new SessionTokenKeys("k2", Map.of("k2", K1)));
        assertInvalid(fresh);
    }

    @Test
    void issuingNeedsAnActiveKey() {
        keys.set(new SessionTokenKeys(null, Map.of("k1", K1)));
        assertThat(tokens.canIssue()).isFalse();
        assertThatThrownBy(() -> tokens.seal(session("a")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void keySetValidation() {
        assertThatThrownBy(() -> new SessionTokenKeys("k1", Map.of("k1", new byte[31])))
                .hasMessageContaining("at least 32 bytes");
        assertThatThrownBy(() -> new SessionTokenKeys("k1", Map.of("bad id", K1)))
                .hasMessageContaining("key id");
        assertThatThrownBy(() -> new SessionTokenKeys("missing", Map.of("k1", K1)))
                .hasMessageContaining("not defined");
        assertThat(new SessionTokenKeys("k1", Map.of("k1", K1)).toString())
                .doesNotContain(Base64.getEncoder().encodeToString(K1));
    }

    @Test
    void parentSecretFingerprintDetectsInPlaceRotation() {
        S3SessionTokens.Session session = tokens.open(tokens.seal(session("alice")));
        assertThat(session.parentFingerprint()).hasSize(32);
        assertThat(tokens.parentMatches(session, "parent-secret")).isTrue();
        assertThat(tokens.parentMatches(session, "rotated-secret")).isFalse();
        // The fingerprint is keyed: once its sealing key is gone nothing matches.
        keys.set(new SessionTokenKeys("k2", Map.of("k2", K2)));
        assertThat(tokens.parentMatches(session, "parent-secret")).isFalse();
    }

    @Test
    void sealedKeyMaterialIsCopied() {
        byte[] raw = K1.clone();
        SessionTokenKeys set = new SessionTokenKeys("k1", Map.of("k1", raw));
        raw[0] ^= 1;
        set.keys().get("k1")[1] ^= 1;
        set.key("k1").orElseThrow()[2] ^= 1;
        assertThat(set.key("k1").orElseThrow()).isEqualTo(K1);
    }

    private S3SessionTokens.Session session(String user) {
        return tokens.newSession(Principal.user(user), "AKID", "parent-secret", 0, 1);
    }

    private void assertInvalid(String token) {
        assertThatThrownBy(() -> tokens.open(token))
                .isInstanceOfSatisfying(S3Exception.class,
                        e -> assertThat(e.error()).isEqualTo(S3ErrorCode.INVALID_TOKEN))
                .hasMessageNotContaining(token.isEmpty() ? "\u0000" : token);
    }

    private static byte[] key(int seed) {
        byte[] k = new byte[32];
        for (int i = 0; i < k.length; i++) {
            k[i] = (byte) (seed * 31 + i);
        }
        return k;
    }
}
