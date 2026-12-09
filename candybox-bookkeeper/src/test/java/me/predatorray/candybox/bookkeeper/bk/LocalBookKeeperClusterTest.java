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
package me.predatorray.candybox.bookkeeper.bk;

import static me.predatorray.candybox.bookkeeper.bk.LocalBookKeeperCluster.FOUR_LETTER_WORDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class LocalBookKeeperClusterTest {

    private String saved;

    @BeforeEach
    void save() {
        saved = System.getProperty(FOUR_LETTER_WORDS);
    }

    @AfterEach
    void restore() {
        if (saved == null) {
            System.clearProperty(FOUR_LETTER_WORDS);
        } else {
            System.setProperty(FOUR_LETTER_WORDS, saved);
        }
    }

    @Test
    void allowsStatAlongsideZooKeepersDefault() {
        System.clearProperty(FOUR_LETTER_WORDS);
        LocalBookKeeperCluster.allowStatCommand();
        assertThat(System.getProperty(FOUR_LETTER_WORDS)).isEqualTo("srvr,stat");
    }

    @Test
    void keepsAnOperatorAllowListAndAddsStatOnce() {
        System.setProperty(FOUR_LETTER_WORDS, "ruok,mntr");
        LocalBookKeeperCluster.allowStatCommand();
        LocalBookKeeperCluster.allowStatCommand();
        assertThat(System.getProperty(FOUR_LETTER_WORDS)).isEqualTo("ruok,mntr,stat");

        System.setProperty(FOUR_LETTER_WORDS, "*");
        LocalBookKeeperCluster.allowStatCommand();
        assertThat(System.getProperty(FOUR_LETTER_WORDS)).isEqualTo("*");
    }

    @Test
    void rejectsInvalidArgumentsBeforeStartingAnything() {
        assertThatThrownBy(() -> LocalBookKeeperCluster.start(0, 1, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LocalBookKeeperCluster.start(2181, 0, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
