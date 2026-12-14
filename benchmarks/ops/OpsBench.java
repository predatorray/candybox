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

import java.io.FileWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Optional;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.client.CandyboxClient.PartUploadInfo;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.CandyboxKeys;
import me.predatorray.candybox.coordination.CoordinationService;
import me.predatorray.candybox.coordination.LeaseInfo;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
import me.predatorray.candybox.protocol.transport.TcpTransport;
import me.predatorray.candybox.protocol.transport.Transport;

/**
 * Times the operations whose cost should not grow with the data they touch, through Candybox's
 * native client (warp cannot issue them: S3 has no rename or delete-by-prefix, and warp has no
 * CopyObject test). Each test also times the operation that does grow, on the same cluster in the
 * same run, as the contrast.
 *
 * <pre>
 *   java -cp 'lib/*' OpsBench.java --zk HOST:PORT --out FILE.json TEST [OPTIONS]
 *
 *   copy           --sizes 1KiB,1MiB,64MiB,1GiB --repeat 20
 *       Upload one object per size (timed: grows with size), then copy it --repeat times within
 *       the bucket (timed: should not grow with size).
 *   rename         --sizes ... --repeat 20
 *       Upload one object per size, then rename it --repeat times to keys in the same partition
 *       and --repeat times to keys in other partitions.
 *   delete-prefix  --counts 1000,10000,100000 --threads 32 --baseline-keys 2000
 *       Per count, write that many 1-byte objects under a fresh prefix (timed), delete the prefix
 *       with one call (timed: should not grow with the count) and confirm the listing is empty.
 *       Once, delete --baseline-keys objects one by one with --threads workers to measure the
 *       key-by-key rate that a store without prefix delete is limited to.
 *
 *   Common: --partitions 8 (the bucket's partition count; 8 is the shipped default)
 * </pre>
 *
 * Runs as a single-file source program against the benchmarked release's own client jars, so it
 * needs no build step. Objects larger than one part are uploaded with multipart upload (8 MiB
 * parts), which every release supports, unlike streamed uploads.
 */
public final class OpsBench {

    private static final int PART_BYTES = 8 << 20;
    private static final int WARMUP = 3;
    private static final long SETTLED_MILLIS = 10_000;
    private static final long SETTLE_LIMIT_MILLIS = 180_000;

    public static void main(String[] argv) throws Exception {
        Map<String, String> opts = new LinkedHashMap<>();
        String test = null;
        for (int i = 0; i < argv.length; i++) {
            if (argv[i].startsWith("--")) {
                opts.put(argv[i].substring(2), argv[++i]);
            } else if (test == null) {
                test = argv[i];
            } else {
                throw new IllegalArgumentException("unexpected argument " + argv[i]);
            }
        }
        if (test == null || !opts.containsKey("zk") || !opts.containsKey("out")) {
            System.err.println("usage: OpsBench --zk HOST:PORT --out FILE TEST [OPTIONS]");
            System.exit(2);
        }
        int partitions = Integer.parseInt(opts.getOrDefault("partitions", "8"));
        String box = "ops-" + test + "-" + Long.toString(System.currentTimeMillis(), 36);

        Transport transport = new TcpTransport();
        CoordinationService coordination =
                new ZooKeeperCoordinationService(opts.get("zk"), SystemClock.INSTANCE);
        try (CandyboxClient client =
                     new CandyboxClient(transport, coordination, CandyboxConfig.builder().build())) {
            client.createBox(box, partitions);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("test", test);
            result.put("bucket_partitions", partitions);
            result.put("settle_ms", round(waitForStableOwners(coordination, box, partitions)));
            Map<Integer, Integer> placement = owners(coordination, box, partitions);
            result.put("partitions_per_node", perNode(placement));
            switch (test) {
                case "copy" -> result.put("results", copyOrRename(client, box, partitions, false,
                        sizes(opts.getOrDefault("sizes", "1KiB,1MiB,64MiB")),
                        Integer.parseInt(opts.getOrDefault("repeat", "20"))));
                case "rename" -> result.put("results", copyOrRename(client, box, partitions, true,
                        sizes(opts.getOrDefault("sizes", "1KiB,1MiB,64MiB")),
                        Integer.parseInt(opts.getOrDefault("repeat", "20"))));
                case "delete-prefix" -> deletePrefix(client, box, result,
                        ints(opts.getOrDefault("counts", "1000,10000")),
                        Integer.parseInt(opts.getOrDefault("threads", "32")),
                        Integer.parseInt(opts.getOrDefault("baseline-keys", "2000")));
                default -> throw new IllegalArgumentException("unknown test " + test);
            }
            // A partition that changed owner while the test ran makes its timings suspect.
            boolean moved = !owners(coordination, box, partitions).equals(placement);
            result.put("placement_changed", moved);
            if (moved) {
                log("partitions of " + box + " changed owner during the test; timings may include handovers");
            }
            try {
                client.deleteRangeByPrefix(box, "");
            } catch (RuntimeException e) {
                log("cleanup of " + box + " failed: " + e.getMessage());
            }
            try (Writer w = new FileWriter(opts.get("out"), StandardCharsets.UTF_8)) {
                w.write(toJson(result));
                w.write('\n');
            }
        } finally {
            transport.close();
            coordination.close();
        }
        log("done");
        System.exit(0);
    }

    // ---- partition placement ----------------------------------------------------------------

    /** Current owner node of each partition that has one, by partition. */
    private static Map<Integer, Integer> owners(CoordinationService coordination, String box,
            int partitions) {
        Map<Integer, Integer> owners = new TreeMap<>();
        for (int p = 0; p < partitions; p++) {
            Optional<LeaseInfo> holder = coordination.leaseHolder(CandyboxKeys.ownerResource(box, p));
            if (holder.isPresent()) {
                owners.put(p, holder.get().ownerNodeId());
            }
        }
        return owners;
    }

    /** Number of the bucket's partitions each node owns, by node id. */
    private static Map<String, Object> perNode(Map<Integer, Integer> owners) {
        Map<Integer, Integer> counts = new TreeMap<>();
        for (int node : owners.values()) {
            counts.merge(node, 1, Integer::sum);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        counts.forEach((node, n) -> out.put(String.valueOf(node), n));
        return out;
    }

    /**
     * A new bucket starts with every partition on the node that created it, and the balancer may
     * move some of them over the next rounds; a partition does not answer while it moves. Timing
     * during that would measure handovers, so wait until every partition has an owner and no owner
     * has changed for {@link #SETTLED_MILLIS} (two balancer rounds at the default interval). The
     * balancer evens out partitions per node across all buckets, not within one bucket, so the
     * settled placement need not be even: it is recorded, not required. Gives up after
     * {@link #SETTLE_LIMIT_MILLIS} and returns -1.
     */
    private static double waitForStableOwners(CoordinationService coordination, String box,
            int partitions) throws InterruptedException {
        long start = System.nanoTime();
        long deadline = start + SETTLE_LIMIT_MILLIS * 1_000_000L;
        Map<Integer, Integer> last = null;
        long stableSince = 0;
        while (System.nanoTime() < deadline) {
            Map<Integer, Integer> owners = owners(coordination, box, partitions);
            long now = System.nanoTime();
            if (!owners.equals(last)) {
                last = owners;
                stableSince = now;
            } else if (owners.size() == partitions
                    && now - stableSince >= SETTLED_MILLIS * 1_000_000L) {
                double waited = ms(start);
                log(String.format(Locale.ROOT, "partitions of %s stable after %.0f ms; per node: %s",
                        box, waited, perNode(owners)));
                return waited;
            }
            Thread.sleep(500);
        }
        log("partitions of " + box + " did not stop moving within " + SETTLE_LIMIT_MILLIS
                + " ms; timings may include handovers");
        return -1;
    }

    // ---- copy and rename --------------------------------------------------------------------

    private static List<Map<String, Object>> copyOrRename(CandyboxClient client, String box,
            int partitions, boolean rename, List<Long> sizes, int repeat) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (long size : sizes) {
            String src = "src-" + size;
            long t0 = System.nanoTime();
            upload(client, box, src, size);
            double uploadMs = ms(t0);
            log(String.format(Locale.ROOT, "%s: uploaded %s in %.0f ms", rename ? "rename" : "copy",
                    human(size), uploadMs));
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("size_bytes", size);
            row.put("upload_ms", round(uploadMs));
            if (rename) {
                // Rename moves the key, so each series renames along a chain: k0 -> k1 -> k2 ...
                String current = src;
                for (String kind : List.of("same_partition", "cross_partition")) {
                    List<Double> samples = new ArrayList<>();
                    for (int i = 0; i < WARMUP + repeat; i++) {
                        String next = keyFor(current, kind.equals("same_partition"), partitions,
                                "r-" + size + "-" + kind + "-" + i);
                        long t = System.nanoTime();
                        client.renameCandy(box, current, next, null);
                        if (i >= WARMUP) {
                            samples.add(ms(t));
                        }
                        current = next;
                    }
                    row.put(kind, stats(samples));
                }
            } else {
                List<Double> samples = new ArrayList<>();
                for (int i = 0; i < WARMUP + repeat; i++) {
                    long t = System.nanoTime();
                    client.copyCandy(box, src, "c-" + size + "-" + i, null);
                    if (i >= WARMUP) {
                        samples.add(ms(t));
                    }
                }
                row.put("copy", stats(samples));
            }
            log(rename ? "rename " + human(size) + ": " + row : "copy " + human(size) + ": " + row);
            rows.add(row);
        }
        return rows;
    }

    /** A key near {@code base} whose partition is (or is not) the same as {@code from}'s. */
    private static String keyFor(String from, boolean samePartition, int partitions, String base) {
        int p = Partitioning.partitionOf(from, partitions);
        for (int salt = 0; ; salt++) {
            String candidate = base + "-" + salt;
            if ((Partitioning.partitionOf(candidate, partitions) == p) == samePartition) {
                return candidate;
            }
        }
    }

    /** Uploads {@code size} random bytes: one PUT up to a part, multipart above that. */
    private static void upload(CandyboxClient client, String box, String key, long size) {
        Random random = new Random(size);
        if (size <= PART_BYTES) {
            byte[] data = new byte[(int) size];
            random.nextBytes(data);
            client.putCandy(box, key, data, "application/octet-stream", Map.of(), null);
            return;
        }
        String uploadId = client.createMultipartUpload(box, key, "application/octet-stream", Map.of());
        List<PartUploadInfo> parts = new ArrayList<>();
        byte[] part = new byte[PART_BYTES];
        long left = size;
        for (int n = 1; left > 0; n++) {
            int len = (int) Math.min(PART_BYTES, left);
            byte[] data = len == PART_BYTES ? part : new byte[len];
            random.nextBytes(data);
            parts.add(client.uploadPart(box, key, uploadId, n, data));
            left -= len;
        }
        client.completeMultipartUpload(box, key, uploadId, parts, null);
    }

    // ---- delete by prefix -------------------------------------------------------------------

    private static void deletePrefix(CandyboxClient client, String box, Map<String, Object> result,
            List<Long> counts, int threads, int baselineKeys) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            // Key-by-key deletion rate: what deleting a prefix costs without a prefix delete.
            load(client, pool, box, "one-by-one/", baselineKeys, threads);
            long t0 = System.nanoTime();
            parallel(pool, baselineKeys, threads,
                    i -> client.deleteCandy(box, String.format("one-by-one/%09d", i)));
            double perKeyMs = ms(t0);
            double keysPerSecond = baselineKeys / (perKeyMs / 1000.0);
            Map<String, Object> baseline = new LinkedHashMap<>();
            baseline.put("keys", baselineKeys);
            baseline.put("threads", threads);
            baseline.put("delete_ms", round(perKeyMs));
            baseline.put("keys_per_second", round(keysPerSecond));
            result.put("key_by_key", baseline);
            log("key-by-key: " + baseline);

            List<Map<String, Object>> rows = new ArrayList<>();
            for (long count : counts) {
                String prefix = "n" + count + "/";
                double loadMs = load(client, pool, box, prefix, (int) count, threads);
                long t = System.nanoTime();
                client.deleteRangeByPrefix(box, prefix);
                double deleteMs = ms(t);
                t = System.nanoTime();
                int left = client.listCandies(box, prefix, null, 10).entries().size();
                double verifyMs = ms(t);
                if (left != 0) {
                    throw new IllegalStateException(left + " keys still listed under " + prefix);
                }
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("keys", count);
                row.put("load_ms", round(loadMs));
                row.put("delete_prefix_ms", round(deleteMs));
                row.put("list_after_ms", round(verifyMs));
                row.put("key_by_key_estimate_ms", round(count / keysPerSecond * 1000.0));
                log("delete-prefix: " + row);
                rows.add(row);
            }
            result.put("results", rows);
        } finally {
            pool.shutdownNow();
        }
    }

    private static double load(CandyboxClient client, ExecutorService pool, String box,
            String prefix, int count, int threads) throws Exception {
        byte[] one = {42};
        long t0 = System.nanoTime();
        parallel(pool, count, threads, i -> client.putCandy(box, String.format("%s%09d", prefix, i),
                one, "application/octet-stream", Map.of(), null));
        double loadMs = ms(t0);
        log(String.format(Locale.ROOT, "loaded %d keys under %s in %.0f ms", count, prefix, loadMs));
        return loadMs;
    }

    private interface IndexTask {
        void run(int index) throws Exception;
    }

    private static void parallel(ExecutorService pool, int count, int threads, IndexTask task)
            throws Exception {
        AtomicInteger next = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < threads; w++) {
            futures.add(pool.submit(() -> {
                for (int i = next.getAndIncrement(); i < count; i = next.getAndIncrement()) {
                    task.run(i);
                }
                return null;
            }));
        }
        for (Future<?> f : futures) {
            f.get();
        }
    }

    // ---- helpers ----------------------------------------------------------------------------

    private static Map<String, Object> stats(List<Double> samples) {
        List<Double> sorted = new ArrayList<>(samples);
        Collections.sort(sorted);
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("samples", sorted.size());
        s.put("p50_ms", round(percentile(sorted, 50)));
        s.put("p90_ms", round(percentile(sorted, 90)));
        s.put("max_ms", round(sorted.get(sorted.size() - 1)));
        return s;
    }

    private static double percentile(List<Double> sorted, int p) {
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static double ms(long startNanos) {
        return (System.nanoTime() - startNanos) / 1e6;
    }

    private static double round(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static List<Long> sizes(String spec) {
        List<Long> out = new ArrayList<>();
        for (String s : spec.split(",")) {
            String t = s.trim();
            long unit = 1;
            if (t.endsWith("KiB")) {
                unit = 1L << 10;
            } else if (t.endsWith("MiB")) {
                unit = 1L << 20;
            } else if (t.endsWith("GiB")) {
                unit = 1L << 30;
            }
            out.add(Long.parseLong(t.replaceAll("[A-Za-z]", "")) * unit);
        }
        return out;
    }

    private static List<Long> ints(String spec) {
        List<Long> out = new ArrayList<>();
        for (String s : spec.split(",")) {
            out.add(Long.parseLong(s.trim()));
        }
        return out;
    }

    private static String human(long bytes) {
        if (bytes >= 1L << 30 && bytes % (1L << 30) == 0) {
            return (bytes >> 30) + " GiB";
        }
        if (bytes >= 1L << 20 && bytes % (1L << 20) == 0) {
            return (bytes >> 20) + " MiB";
        }
        if (bytes >= 1L << 10 && bytes % (1L << 10) == 0) {
            return (bytes >> 10) + " KiB";
        }
        return bytes + " B";
    }

    private static void log(String message) {
        System.err.println("[ops] " + message);
    }

    @SuppressWarnings("unchecked")
    private static String toJson(Object value) {
        if (value instanceof Map<?, ?> map) {
            StringBuilder sb = new StringBuilder("{");
            for (Map.Entry<String, Object> e : ((Map<String, Object>) map).entrySet()) {
                if (sb.length() > 1) {
                    sb.append(',');
                }
                sb.append('"').append(e.getKey()).append("\":").append(toJson(e.getValue()));
            }
            return sb.append('}').toString();
        }
        if (value instanceof List<?> list) {
            StringBuilder sb = new StringBuilder("[");
            for (Object o : list) {
                if (sb.length() > 1) {
                    sb.append(',');
                }
                sb.append(toJson(o));
            }
            return sb.append(']').toString();
        }
        if (value instanceof String s) {
            return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
        }
        return String.valueOf(value);
    }

    private OpsBench() {
    }
}
