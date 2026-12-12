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
package me.predatorray.candybox.lsm.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import me.predatorray.candybox.bookkeeper.LedgerConfig;
import me.predatorray.candybox.bookkeeper.LedgerEntry;
import me.predatorray.candybox.bookkeeper.LedgerStore;
import me.predatorray.candybox.bookkeeper.ReadableLedger;
import me.predatorray.candybox.bookkeeper.WritableLedger;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.config.CandyboxConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Before/after micro-benchmark for #275: how long large PUTs keep a partition's other requests
 * waiting. Not part of the normal test run; run it explicitly with
 *
 * <pre>
 * mvn -pl candybox-lsm -am test -Dtest=PutLockHoldBenchmark -Dsurefire.failIfNoSpecifiedTests=false \
 *     -Dcandybox.bench=true -Dmaven.test.redirectTestOutputToFile=false
 * </pre>
 *
 * <p>One writer thread issues {@code bench.puts} buffered PUTs of {@code bench.size} bytes (16 MiB
 * by default, the largest single-frame body) into one partition, while a prober thread issues a
 * 1 KiB PUT to the same partition every millisecond and records how long each took from its
 * scheduled start (probes missed while blocked count too): that is the time a small request waits
 * for the partition write lock. The writer pauses {@code bench.gapMillis}
 * between PUTs (a client receiving the next body); without a gap the old path's non-fair lock lets
 * the writer barge back in and can starve the prober across several PUTs. "before" disables the dedicated path
 * ({@code syrupDedicatedThresholdBytes=0}, which is exactly the pre-#275 code path: every byte,
 * CRC32C and MD5 under the write lock); "after" uses the default threshold. The ledger store is the
 * in-memory fake, optionally with an artificial delay per append ({@code bench.appendMicros}) and
 * per ledger creation ({@code bench.createMicros}) standing in for BookKeeper round trips. Each
 * scenario runs {@code bench.runs} times. {@code -Dbench.mode=part} uploads the large bodies as
 * multipart parts ({@code uploadPart}) instead of PUTs, and {@code -Dbench.writers=N} runs N
 * large writers concurrently (each issuing {@code bench.puts} writes). The report also counts the
 * ledgers each run created.
 *
 * <p>Limits: an in-memory store with synthetic delays is not BookKeeper or ZooKeeper (real ledger
 * creation is a ZooKeeper write, and real appends contend for bookie bandwidth), and one partition
 * on one JVM shows lock contention only, not cluster throughput or heap pressure from many
 * concurrent large writes. Treat its numbers as relative; the report shows the median of the per-run medians and
 * p99s.
 */
@EnabledIfSystemProperty(named = "candybox.bench", matches = "true")
class PutLockHoldBenchmark {

    private static final int PUTS = Integer.getInteger("bench.puts", 20);
    private static final int WRITERS = Integer.getInteger("bench.writers", 1);
    private static final int SIZE = Integer.getInteger("bench.size", 16 << 20);
    private static final int RUNS = Integer.getInteger("bench.runs", 5);
    private static final long APPEND_MICROS = Long.getLong("bench.appendMicros", 0);
    private static final long CREATE_MICROS = Long.getLong("bench.createMicros", 0);
    private static final long GAP_MILLIS = Long.getLong("bench.gapMillis", 5);
    private static final boolean PARTS = "part".equals(System.getProperty("bench.mode", "put"));

    @Test
    void report() throws Exception {
        System.out.printf("PutLockHoldBenchmark: %d writer(s) x %d x %d-byte "
                        + (PARTS ? "parts" : "PUTs") + " per run, %d runs, append delay "
                        + "%d us, create delay %d us, gap %d ms, %d CPUs, %s%n", WRITERS, PUTS,
                SIZE, RUNS,
                APPEND_MICROS, CREATE_MICROS, GAP_MILLIS, Runtime.getRuntime().availableProcessors(),
                System.getProperty("java.vm.name") + " " + System.getProperty("java.version"));
        byte[] body = new byte[SIZE];
        new Random(275).nextBytes(body);
        run("warm-up", 0, body, 1);
        run("warm-up", 4L << 20, body, 1);
        for (int i = 0; i < 2; i++) {
            run("before (threshold=0)", 0, body, RUNS);
            run("after (threshold=4MiB)", 4L << 20, body, RUNS);
        }
    }

    private static void run(String label, long threshold, byte[] body, int runs) throws Exception {
        List<Double> probeMedians = new ArrayList<>();
        List<Double> probeP99s = new ArrayList<>();
        List<Double> probeMaxes = new ArrayList<>();
        List<Double> putMedians = new ArrayList<>();
        List<Double> probeCounts = new ArrayList<>();
        List<Double> ledgers = new ArrayList<>();
        for (int r = 0; r < runs; r++) {
            Result result = once(threshold, body);
            probeMedians.add(percentile(result.probeMillis, 50));
            probeP99s.add(percentile(result.probeMillis, 99));
            probeMaxes.add(percentile(result.probeMillis, 100));
            putMedians.add(percentile(result.putMillis, 50));
            probeCounts.add((double) result.probeMillis.size());
            ledgers.add((double) result.ledgersCreated);
        }
        if (label.startsWith("warm-up")) {
            return;
        }
        System.out.printf("%-24s small PUT: median %7.2f ms, p99 %7.2f ms, max %7.2f ms, "
                        + "%6.0f probes | %d MiB %s: median %7.2f ms | %3.0f ledgers created%n",
                label, median(probeMedians), median(probeP99s), median(probeMaxes),
                median(probeCounts), SIZE >> 20, PARTS ? "part" : "PUT", median(putMedians),
                median(ledgers));
    }

    private record Result(List<Double> probeMillis, List<Double> putMillis, int ledgersCreated) {
    }

    private static Result once(long threshold, byte[] body) throws Exception {
        CandyboxConfig config = CandyboxConfig.builder()
                .syrupDedicatedThresholdBytes(threshold)
                .memtableFlushThresholdBytes(64L << 20) // keep flushes out of the measurement
                .build();
        try (InMemoryLedgerStore memory = new InMemoryLedgerStore()) {
            LedgerStore store = new DelayedLedgerStore(memory);
            BoxEngine engine = BoxEngine.createNew(BoxName.of("bench-box"), config, store, 1,
                    System::currentTimeMillis, 1L);
            try {
                List<Double> probes = Collections.synchronizedList(new ArrayList<>());
                List<Double> puts = new ArrayList<>();
                AtomicBoolean done = new AtomicBoolean();
                byte[] small = new byte[1024];
                Thread prober = new Thread(() -> {
                    // A fixed schedule (one probe per millisecond), each latency measured from
                    // its scheduled start, so probes that could not be issued while the prober
                    // was blocked still count (no coordinated omission).
                    long period = TimeUnit.MILLISECONDS.toNanos(1);
                    long next = System.nanoTime();
                    int i = 0;
                    while (!done.get()) {
                        long wait = next - System.nanoTime();
                        if (wait > 0) {
                            LockSupport.parkNanos(wait);
                        }
                        engine.putCandy(CandyKey.of("probe-" + (i++ % 64)), small, null, Map.of(),
                                null);
                        long end = System.nanoTime();
                        while (next <= end) {
                            probes.add((end - next) / 1e6);
                            next += period;
                        }
                    }
                }, "bench-prober");
                String uploadId = PARTS
                        ? engine.createMultipartUpload(CandyKey.of("mp"), null, Map.of()) : null;
                prober.start();
                int ledgersBefore = memory.listLedgers().size();
                List<Thread> writers = new ArrayList<>();
                for (int w = 0; w < WRITERS; w++) {
                    int writer = w;
                    Thread t = new Thread(() -> {
                        for (int i = 0; i < PUTS; i++) {
                            int n = writer * PUTS + i;
                            long start = System.nanoTime();
                            if (PARTS) {
                                engine.uploadPart(uploadId, n + 1, body);
                            } else {
                                engine.putCandy(CandyKey.of("big-" + n), body, null, Map.of(),
                                        null);
                            }
                            synchronized (puts) {
                                puts.add((System.nanoTime() - start) / 1e6);
                            }
                            if (GAP_MILLIS > 0) {
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(GAP_MILLIS));
                            }
                        }
                    }, "bench-writer-" + w);
                    t.start();
                    writers.add(t);
                }
                for (Thread t : writers) {
                    t.join();
                }
                done.set(true);
                prober.join();
                return new Result(new ArrayList<>(probes), puts,
                        memory.listLedgers().size() - ledgersBefore);
            } finally {
                engine.close();
            }
        }
    }

    private static double median(List<Double> values) {
        return percentile(values, 50);
    }

    private static double percentile(List<Double> values, double p) {
        List<Double> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        if (sorted.isEmpty()) {
            return Double.NaN;
        }
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static void pause(long micros) {
        if (micros > 0) {
            LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(micros));
        }
    }

    /** Adds a fixed delay to each append and ledger creation, standing in for BookKeeper I/O. */
    private static final class DelayedLedgerStore implements LedgerStore {
        private final LedgerStore delegate;

        DelayedLedgerStore(LedgerStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public WritableLedger createLedger(LedgerConfig config) {
            pause(CREATE_MICROS);
            WritableLedger ledger = delegate.createLedger(config);
            return new WritableLedger() {
                @Override
                public long append(byte[] data) {
                    pause(APPEND_MICROS);
                    return ledger.append(data);
                }

                @Override
                public LedgerEntry read(long entryId) {
                    return ledger.read(entryId);
                }

                @Override
                public List<LedgerEntry> readRange(long firstEntryId, long lastEntryId) {
                    return ledger.readRange(firstEntryId, lastEntryId);
                }

                @Override
                public long ledgerId() {
                    return ledger.ledgerId();
                }

                @Override
                public long lastAddConfirmed() {
                    return ledger.lastAddConfirmed();
                }

                @Override
                public boolean isSealed() {
                    return ledger.isSealed();
                }

                @Override
                public Map<String, byte[]> customMetadata() {
                    return ledger.customMetadata();
                }

                @Override
                public void close() {
                    ledger.close();
                }
            };
        }

        @Override
        public ReadableLedger openLedger(long ledgerId) {
            return delegate.openLedger(ledgerId);
        }

        @Override
        public ReadableLedger recoverOpen(long ledgerId) {
            return delegate.recoverOpen(ledgerId);
        }

        @Override
        public void deleteLedger(long ledgerId) {
            delegate.deleteLedger(ledgerId);
        }

        @Override
        public List<Long> listLedgers() {
            return delegate.listLedgers();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
