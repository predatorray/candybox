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

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs streamed uploads (PUT / UploadPart bodies larger than one frame, see {@link S3UploadStreamer})
 * off the {@code s3.worker-threads} pool (#276). A streamed upload reads its body as the client
 * sends it, so it holds a thread for as long as the client takes. On a worker thread it would
 * stall every connection pinned to that thread; here each upload has a thread of its own, created
 * on demand and retired after a minute idle, and at most {@code s3.streamed-uploads.max} run at
 * once. One more is refused (the caller answers {@code 503 SlowDown}) rather than queued, so a
 * refused client retries instead of waiting behind slow uploads with its body unread.
 */
final class S3StreamedUploads implements AutoCloseable {

    private static final long THREAD_KEEP_ALIVE_SECONDS = 60;
    /** On close, running uploads get this long to finish before they are interrupted. */
    static final long DRAIN_MILLIS = 10_000;

    private final int max;
    private final long drainMillis;
    private final Semaphore permits;
    private final ThreadPoolExecutor executor;
    private final AtomicLong started = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();

    S3StreamedUploads(int max) {
        this(max, DRAIN_MILLIS);
    }

    S3StreamedUploads(int max, long drainMillis) {
        this.drainMillis = drainMillis;
        if (max < 1) {
            throw new IllegalArgumentException("s3.streamed-uploads.max must be positive");
        }
        this.max = max;
        this.permits = new Semaphore(max);
        AtomicInteger ids = new AtomicInteger();
        ThreadFactory threads = runnable -> {
            Thread t = new Thread(runnable, "s3-streamed-upload-" + ids.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        // max core threads, each retired when idle: a thread is started for an upload whenever
        // fewer than max exist, and the permits keep the queue from ever holding a waiting upload.
        this.executor = new ThreadPoolExecutor(max, max, THREAD_KEEP_ALIVE_SECONDS, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), threads);
        this.executor.allowCoreThreadTimeOut(true);
    }

    /** A started upload; {@link #dropped} runs instead of it if shutdown drops it unstarted. */
    private final class Task implements Runnable {
        private final Runnable upload;
        private final Runnable dropped;

        Task(Runnable upload, Runnable dropped) {
            this.upload = upload;
            this.dropped = dropped;
        }

        @Override
        public void run() {
            try {
                upload.run();
            } finally {
                permits.release();
            }
        }

        void drop() {
            try {
                dropped.run();
            } finally {
                permits.release();
            }
        }
    }

    /**
     * Starts {@code upload} on a thread of its own, or returns false (counted as rejected) when
     * {@link #max()} uploads are already running or the gateway is shutting down. If the gateway
     * shuts down before the upload got a thread, {@code dropped} runs instead (on the closing
     * thread) to release what the upload holds.
     */
    boolean tryStart(Runnable upload, Runnable dropped) {
        if (!permits.tryAcquire()) {
            rejected.incrementAndGet();
            return false;
        }
        try {
            executor.execute(new Task(upload, dropped));
        } catch (RejectedExecutionException shutDown) {
            permits.release();
            rejected.incrementAndGet();
            return false;
        }
        started.incrementAndGet();
        return true;
    }

    int max() {
        return max;
    }

    /** Streamed uploads running now. */
    int active() {
        return max - permits.availablePermits();
    }

    long startedTotal() {
        return started.get();
    }

    long rejectedTotal() {
        return rejected.get();
    }

    /** Prometheus exposition of the gauges and counters above. */
    String metrics() {
        return "# HELP candybox_s3_streamed_uploads_active Streamed uploads (bodies over one frame)"
                + " running on this gateway.\n"
                + "# TYPE candybox_s3_streamed_uploads_active gauge\n"
                + "candybox_s3_streamed_uploads_active " + active() + "\n"
                + "# HELP candybox_s3_streamed_uploads_max The s3.streamed-uploads.max cap.\n"
                + "# TYPE candybox_s3_streamed_uploads_max gauge\n"
                + "candybox_s3_streamed_uploads_max " + max + "\n"
                + "# HELP candybox_s3_streamed_uploads_started_total Streamed uploads started.\n"
                + "# TYPE candybox_s3_streamed_uploads_started_total counter\n"
                + "candybox_s3_streamed_uploads_started_total " + startedTotal() + "\n"
                + "# HELP candybox_s3_streamed_uploads_rejected_total Streamed uploads refused with"
                + " 503 SlowDown at the s3.streamed-uploads.max cap.\n"
                + "# TYPE candybox_s3_streamed_uploads_rejected_total counter\n"
                + "candybox_s3_streamed_uploads_rejected_total " + rejectedTotal() + "\n";
    }

    /**
     * Refuses new uploads, lets running ones finish for up to {@link #DRAIN_MILLIS}, then
     * interrupts the rest (their bodies fail) and releases any that never got a thread.
     */
    @Override
    public void close() {
        executor.shutdown();
        try {
            executor.awaitTermination(drainMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (Runnable unstarted : executor.shutdownNow()) {
            if (unstarted instanceof Task task) {
                task.drop();
            }
        }
    }
}
