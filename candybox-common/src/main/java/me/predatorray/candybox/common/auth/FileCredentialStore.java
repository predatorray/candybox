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
package me.predatorray.candybox.common.auth;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.concurrent.PeriodicGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The file-backed {@link CredentialStore}: one properties file (typically a mounted Kubernetes
 * Secret) holding every kind of credential. Reloaded automatically when the file's modification
 * time changes (checked at most once a second), so credential rotation needs no restart.
 *
 * <pre>
 *   # SASL PLAIN verifiers — produced by `candybox make-credentials` (PBKDF2; `plain:` works for dev)
 *   sasl.user.alice = pbkdf2-sha256:120000:&lt;saltB64&gt;:&lt;hashB64&gt;
 *   # SASL SCRAM-SHA-256 credentials
 *   sasl.scram-sha-256.alice = salt=&lt;b64&gt;,iterations=4096,storedKey=&lt;b64&gt;,serverKey=&lt;b64&gt;
 *   # Optional principal mapping (default User:&lt;username&gt;)
 *   sasl.principal.s3-gw = Gateway:s3-gw
 *   # S3 access keys (SigV4 needs the actual secret — protect this file)
 *   s3.key.AKIAEXAMPLE.secret = wJalr...
 *   s3.key.AKIAEXAMPLE.principal = User:alice
 *   # S3 session-token sealing keys (base64, >= 32 bytes; identical on every gateway replica)
 *   s3.sts.key.k1 = &lt;base64&gt;
 *   s3.sts.active-key = k1
 * </pre>
 *
 * <p>The {@code s3.sts.*} section is validated on its own: an invalid entry there (bad base64, a
 * short key, an undefined active key, several keys with no {@code s3.sts.active-key} and no still
 * present previous active key) keeps the previously loaded session-token keys (none at first load)
 * while every other credential in the file still loads, so it can never freeze rotation of SASL
 * users or S3 access keys. Each such rejection, like a failed whole-file reload, is logged at WARN
 * and counted by {@link #loadErrors()}.
 */
public final class FileCredentialStore implements CredentialStore, S3KeyStore {

    private static final Logger LOG = LoggerFactory.getLogger(FileCredentialStore.class);

    private static final String PLAIN_PREFIX = "sasl.user.";
    private static final String SCRAM_PREFIX = "sasl.scram-sha-256.";
    private static final String PRINCIPAL_PREFIX = "sasl.principal.";
    private static final String S3_KEY_PREFIX = "s3.key.";
    private static final String STS_KEY_PREFIX = "s3.sts.key.";
    private static final String STS_ACTIVE_KEY = "s3.sts.active-key";
    private static final long RECHECK_INTERVAL_MILLIS = 1000;

    private final Path file;
    private volatile Snapshot snapshot;
    private final PeriodicGate recheckGate;
    private final AtomicLong loadErrors = new AtomicLong();

    public FileCredentialStore(Path file) {
        this.file = file;
        this.snapshot = load(file, SessionTokenKeys.NONE);
        this.recheckGate = new PeriodicGate(SystemClock.INSTANCE, RECHECK_INTERVAL_MILLIS);
    }

    @Override
    public Optional<String> plainVerifier(String username) {
        return Optional.ofNullable(current().plainVerifiers.get(username));
    }

    @Override
    public Optional<ScramCredential> scramCredential(String username) {
        return Optional.ofNullable(current().scramCredentials.get(username));
    }

    @Override
    public Principal principalOf(String username) {
        return current().principals.getOrDefault(username, Principal.user(username));
    }

    @Override
    public Optional<S3Key> s3Key(String accessKeyId) {
        return Optional.ofNullable(current().s3Keys.get(accessKeyId));
    }

    @Override
    public SessionTokenKeys sessionTokenKeys() {
        return current().sessionTokenKeys;
    }

    /** Failed reloads plus rejected {@code s3.sts.*} sections since construction (a metric). */
    public long loadErrors() {
        return loadErrors.get();
    }

    private Snapshot current() {
        // Re-stat the file at most once per interval (off the hot read path) and reload on change.
        recheckGate.runIfDue(this::reloadIfChanged);
        return snapshot;
    }

    private void reloadIfChanged() {
        try {
            Instant mtime = Files.getLastModifiedTime(file).toInstant();
            if (!mtime.equals(snapshot.mtime)) {
                snapshot = load(file, snapshot.sessionTokenKeys);
                LOG.info("Reloaded credentials from {} ({} PLAIN user(s), {} SCRAM user(s))", file,
                        snapshot.plainVerifiers.size(), snapshot.scramCredentials.size());
            }
        } catch (IOException | RuntimeException e) {
            loadErrors.incrementAndGet();
            // Keep serving the last good snapshot; a half-written rotation must not lock everyone out.
            LOG.warn("Failed to reload credentials from {}; keeping previous set: {}", file,
                    e.toString());
        }
    }

    private Snapshot load(Path file, SessionTokenKeys previousSts) {
        Snapshot loaded = Snapshot.load(file, previousSts);
        if (loaded.stsError != null) {
            loadErrors.incrementAndGet();
            LOG.warn("Ignoring the s3.sts.* section of {} ({}); keeping the previous session-token"
                    + " keys {}", file, loaded.stsError, previousSts);
        }
        return loaded;
    }

    private record Snapshot(Instant mtime, Map<String, String> plainVerifiers,
                            Map<String, ScramCredential> scramCredentials,
                            Map<String, Principal> principals, Map<String, S3Key> s3Keys,
                            SessionTokenKeys sessionTokenKeys, String stsError) {

        static Snapshot load(Path file, SessionTokenKeys previousSts) {
            Properties props = new Properties();
            Instant mtime;
            try (InputStream in = Files.newInputStream(file)) {
                mtime = Files.getLastModifiedTime(file).toInstant();
                props.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to read credentials file: " + file, e);
            }
            Map<String, String> plain = new LinkedHashMap<>();
            Map<String, ScramCredential> scram = new LinkedHashMap<>();
            Map<String, Principal> principals = new LinkedHashMap<>();
            Map<String, String> s3Secrets = new LinkedHashMap<>();
            Map<String, Principal> s3Principals = new LinkedHashMap<>();
            Map<String, String> stsKeys = new LinkedHashMap<>();
            String stsActiveKey = null;
            for (String key : props.stringPropertyNames()) {
                String value = props.getProperty(key).trim();
                if (key.startsWith(PLAIN_PREFIX)) {
                    plain.put(key.substring(PLAIN_PREFIX.length()), value);
                } else if (key.startsWith(SCRAM_PREFIX)) {
                    scram.put(key.substring(SCRAM_PREFIX.length()), ScramCredential.parse(value));
                } else if (key.startsWith(PRINCIPAL_PREFIX)) {
                    principals.put(key.substring(PRINCIPAL_PREFIX.length()),
                            Principal.parse(value));
                } else if (key.startsWith(STS_KEY_PREFIX)) {
                    stsKeys.put(key.substring(STS_KEY_PREFIX.length()), value);
                } else if (key.equals(STS_ACTIVE_KEY)) {
                    stsActiveKey = value.isEmpty() ? null : value;
                } else if (key.startsWith(S3_KEY_PREFIX)) {
                    String rest = key.substring(S3_KEY_PREFIX.length());
                    if (rest.endsWith(".secret")) {
                        s3Secrets.put(rest.substring(0, rest.length() - ".secret".length()), value);
                    } else if (rest.endsWith(".principal")) {
                        s3Principals.put(rest.substring(0, rest.length() - ".principal".length()),
                                Principal.parse(value));
                    }
                }
                // Unknown prefixes are not an error: one file serves every credential kind.
            }
            Map<String, S3Key> s3Keys = new LinkedHashMap<>();
            for (Map.Entry<String, String> e : s3Secrets.entrySet()) {
                Principal principal = s3Principals.getOrDefault(e.getKey(),
                        Principal.user(e.getKey()));
                s3Keys.put(e.getKey(), new S3Key(e.getKey(), e.getValue(), principal));
            }
            SessionTokenKeys sts = previousSts;
            String stsError = null;
            try {
                sts = sessionTokenKeys(stsKeys, stsActiveKey, previousSts);
            } catch (IllegalArgumentException e) {
                stsError = e.getMessage();
            }
            return new Snapshot(mtime, Map.copyOf(plain), Map.copyOf(scram),
                    Map.copyOf(principals), Map.copyOf(s3Keys), sts, stsError);
        }

        /**
         * The {@code s3.sts.*} section. Without {@code s3.sts.active-key}, a single key is active;
         * with several, the previously active key stays active while it is still defined (so adding
         * a rotation key cannot silently stop issuance), and otherwise the section is rejected.
         */
        private static SessionTokenKeys sessionTokenKeys(Map<String, String> encoded,
                                                         String activeKey,
                                                         SessionTokenKeys previous) {
            Map<String, byte[]> keys = new LinkedHashMap<>();
            for (Map.Entry<String, String> e : encoded.entrySet()) {
                try {
                    keys.put(e.getKey(), Base64.getDecoder().decode(e.getValue()));
                } catch (IllegalArgumentException ex) {
                    // Never echo the value: it is key material.
                    throw new IllegalArgumentException(
                            "session-token key '" + e.getKey() + "' is not valid base64");
                }
            }
            if (activeKey == null && keys.size() == 1) {
                activeKey = keys.keySet().iterator().next();
            } else if (activeKey == null && keys.size() > 1) {
                if (previous.activeKeyId() == null || !keys.containsKey(previous.activeKeyId())) {
                    throw new IllegalArgumentException("s3.sts.active-key is required when several"
                            + " s3.sts.key.<id> entries are defined");
                }
                activeKey = previous.activeKeyId();
            }
            return new SessionTokenKeys(activeKey, keys);
        }
    }
}
