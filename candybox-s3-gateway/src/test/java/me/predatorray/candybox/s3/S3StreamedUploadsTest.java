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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** The streamed-upload pool on its own (#276). */
class S3StreamedUploadsTest {

    @Test
    void runsAtMostMaxAtOnceAndCountsRefusals() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch running = new CountDownLatch(2);
        try (S3StreamedUploads uploads = new S3StreamedUploads(2, 1_000)) {
            for (int i = 0; i < 2; i++) {
                assertThat(uploads.tryStart(() -> {
                    running.countDown();
                    awaitQuietly(release);
                }, () -> { })).isTrue();
            }
            assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(uploads.active()).isEqualTo(2);
            assertThat(uploads.tryStart(() -> { }, () -> { })).isFalse();
            assertThat(uploads.rejectedTotal()).isEqualTo(1);
            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (uploads.active() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(uploads.active()).isZero();
            assertThat(uploads.tryStart(() -> { }, () -> { })).isTrue();
            assertThat(uploads.startedTotal()).isEqualTo(3);
        }
    }

    @Test
    void closeLetsRunningUploadsFinishThenInterruptsTheRest() throws Exception {
        S3StreamedUploads uploads = new S3StreamedUploads(2, 300);
        CountDownLatch started = new CountDownLatch(2);
        AtomicBoolean quickFinished = new AtomicBoolean();
        AtomicBoolean stuckInterrupted = new AtomicBoolean();
        uploads.tryStart(() -> {
            started.countDown();
            sleepQuietly(100);
            quickFinished.set(true);
        }, () -> { });
        uploads.tryStart(() -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                stuckInterrupted.set(true);
            }
        }, () -> { });
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        long begin = System.nanoTime();
        uploads.close();
        assertThat(quickFinished).isTrue();
        assertThat(System.nanoTime() - begin).isGreaterThanOrEqualTo(
                TimeUnit.MILLISECONDS.toNanos(250));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while ((!stuckInterrupted.get() || uploads.active() > 0)
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(stuckInterrupted).isTrue();
        // Closed: nothing more starts, and the refusal is counted.
        AtomicBoolean ran = new AtomicBoolean();
        assertThat(uploads.tryStart(() -> ran.set(true), () -> ran.set(true))).isFalse();
        assertThat(ran).isFalse();
        assertThat(uploads.active()).isZero();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
