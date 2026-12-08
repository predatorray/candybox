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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The {@code s3.sts.*} section of the credentials file (#251). */
class FileCredentialStoreSessionKeysTest {

    private static final String K1 = Base64.getEncoder().encodeToString(bytes(1));
    private static final String K2 = Base64.getEncoder().encodeToString(bytes(2));

    @TempDir
    Path dir;

    private int bump;

    @Test
    void aSingleKeyIsImplicitlyActive() throws Exception {
        FileCredentialStore store = new FileCredentialStore(write("s3.sts.key.k1=" + K1 + "\n"));
        assertThat(store.sessionTokenKeys().activeKeyId()).isEqualTo("k1");
        assertThat(store.sessionTokenKeys().key("k1")).hasValueSatisfying(
                k -> assertThat(k).isEqualTo(bytes(1)));
        assertThat(store.loadErrors()).isZero();
    }

    @Test
    void addingARotationKeyKeepsThePreviousActiveKey() throws Exception {
        Path file = write("s3.sts.key.k1=" + K1 + "\n");
        FileCredentialStore store = new FileCredentialStore(file);
        rewrite(file, "s3.sts.key.k1=" + K1 + "\ns3.sts.key.k2=" + K2 + "\n");
        assertThat(store.sessionTokenKeys().activeKeyId()).isEqualTo("k1");
        assertThat(store.sessionTokenKeys().keys()).containsOnlyKeys("k1", "k2");
        rewrite(file, "s3.sts.key.k1=" + K1 + "\ns3.sts.key.k2=" + K2 + "\ns3.sts.active-key=k2\n");
        assertThat(store.sessionTokenKeys().activeKeyId()).isEqualTo("k2");
        assertThat(store.loadErrors()).isZero();
    }

    @Test
    void severalKeysWithoutAnActiveKeyAreRejectedAtFirstLoad() throws Exception {
        FileCredentialStore store = new FileCredentialStore(write(
                "s3.key.AKID.secret=s\ns3.sts.key.k1=" + K1 + "\ns3.sts.key.k2=" + K2 + "\n"));
        assertThat(store.sessionTokenKeys()).isEqualTo(SessionTokenKeys.NONE);
        assertThat(store.s3Key("AKID")).isPresent();
        assertThat(store.loadErrors()).isEqualTo(1);
    }

    @Test
    void aBadStsSectionNeitherBlocksStartupNorFreezesOtherCredentials() throws Exception {
        // A node or gateway still starts; the bad section only leaves STS without keys.
        Path file = write("sasl.user.alice=plain:one\ns3.key.AKID.secret=s\n"
                + "s3.sts.key.k1=not*base64\n");
        FileCredentialStore store = new FileCredentialStore(file);
        assertThat(store.plainVerifier("alice")).hasValue("plain:one");
        assertThat(store.sessionTokenKeys()).isEqualTo(SessionTokenKeys.NONE);
        assertThat(store.loadErrors()).isEqualTo(1);

        rewrite(file, "sasl.user.alice=plain:one\ns3.key.AKID.secret=s\ns3.sts.key.k1=" + K1 + "\n");
        assertThat(store.sessionTokenKeys().activeKeyId()).isEqualTo("k1");

        // A later typo in the STS section keeps the previous keys, but the deletion of a
        // compromised access key and a SASL password change in the same edit still apply.
        rewrite(file, "sasl.user.alice=plain:two\ns3.sts.key.k1=" + K1 + "\ns3.sts.active-key=k9\n");
        assertThat(store.s3Key("AKID")).isEmpty();
        assertThat(store.plainVerifier("alice")).hasValue("plain:two");
        assertThat(store.sessionTokenKeys().activeKeyId()).isEqualTo("k1");
        assertThat(store.loadErrors()).isEqualTo(2);

        rewrite(file, "s3.sts.key.k1=" + Base64.getEncoder().encodeToString(new byte[16]) + "\n");
        assertThat(store.sessionTokenKeys().key("k1")).hasValueSatisfying(
                k -> assertThat(k).isEqualTo(bytes(1)));
        assertThat(store.loadErrors()).isEqualTo(3);
    }

    private Path write(String content) throws Exception {
        Path file = dir.resolve("credentials.properties");
        Files.writeString(file, content);
        return file;
    }

    private void rewrite(Path file, String content) throws Exception {
        Files.writeString(file, content);
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().plusSeconds(10 + bump++)));
        Thread.sleep(1_100);
    }

    private static byte[] bytes(int seed) {
        byte[] k = new byte[32];
        for (int i = 0; i < k.length; i++) {
            k[i] = (byte) (seed * 7 + i);
        }
        return k;
    }
}
