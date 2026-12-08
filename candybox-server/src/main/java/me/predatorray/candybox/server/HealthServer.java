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
package me.predatorray.candybox.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.BooleanSupplier;
import me.predatorray.candybox.lsm.engine.BoxEngineStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A tiny HTTP endpoint for orchestration, built on the JDK's {@link HttpServer} so it adds no
 * dependency. Serves:
 *
 * <ul>
 *   <li>{@code GET /healthz} — process liveness; always {@code 200} while the JVM is up.</li>
 *   <li>{@code GET /readyz} — readiness; {@code 200} when the supplied predicate is true (see
 *       {@link CandyboxNode#isReady()}), else {@code 503}. Wire this to a Kubernetes readiness probe.</li>
 *   <li>{@code GET /metrics} — Prometheus text exposition of {@link BoxEngineStats} counters, one
 *       series per owned Box (a {@code box} label) plus a {@code node} label.</li>
 * </ul>
 */
public final class HealthServer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(HealthServer.class);

    private final HttpServer http;
    private java.util.function.Supplier<LedgerRetention.Report> retentionMetrics;

    public void retentionMetrics(java.util.function.Supplier<LedgerRetention.Report> source) {
        retentionMetrics = source;
    }

    private java.util.function.Supplier<StreamedUploads.Stats> streamMetrics;

    /** Also exports the streamed-upload gauges and counters (#248). */
    void streamMetrics(java.util.function.Supplier<StreamedUploads.Stats> source) {
        streamMetrics = source;
    }

    static String renderStreamMetrics(StreamedUploads.Stats stats) {
        return "# HELP candybox_upload_streams_open Streamed uploads open on this node.\n"
                + "# TYPE candybox_upload_streams_open gauge\n"
                + "candybox_upload_streams_open " + stats.open() + "\n"
                + "# HELP candybox_upload_streams_opened_total Streamed uploads opened.\n"
                + "# TYPE candybox_upload_streams_opened_total counter\n"
                + "candybox_upload_streams_opened_total " + stats.opened() + "\n"
                + "# HELP candybox_upload_streams_expired_total Streamed uploads aborted as idle.\n"
                + "# TYPE candybox_upload_streams_expired_total counter\n"
                + "candybox_upload_streams_expired_total " + stats.expired() + "\n"
                + "# HELP candybox_upload_streams_refused_total Streamed uploads refused (BUSY) at the "
                + "open-stream limit.\n"
                + "# TYPE candybox_upload_streams_refused_total counter\n"
                + "candybox_upload_streams_refused_total " + stats.refused() + "\n";
    }

    private String renderRetentionMetrics() {
        if (retentionMetrics == null) { return ""; }
        LedgerRetention.Report report = retentionMetrics.get();
        return "candybox_ledger_enumeration_candidates " + report.candidates() + "\n"
                + "candybox_ledger_enumeration_held " + report.held() + "\n"
                + "candybox_ledger_enumeration_deleted " + report.deleted() + "\n"
                + "candybox_ledger_enumeration_errors " + report.errors() + "\n"
                + "candybox_ledger_enumeration_oldest_age_millis " + report.oldestAgeMillis() + "\n";
    }

    /**
     * @param port        the HTTP port to bind
     * @param nodeId      this node's id, emitted as a {@code node} metric label
     * @param ready       readiness predicate
     * @param statsSource supplies a per-Box stats snapshot at scrape time
     */
    public HealthServer(int port, int nodeId, BooleanSupplier ready,
                        java.util.function.Supplier<Map<String, BoxEngineStats>> statsSource) {
        this(port, nodeId, ready, statsSource, null);
    }

    /**
     * @param metricsToken when non-null, {@code /metrics} demands {@code Authorization: Bearer
     *                     <token>} (the probes stay open — metrics leak Box names and workload
     *                     shape, the probes only a boolean)
     */
    public HealthServer(int port, int nodeId, BooleanSupplier ready,
                        java.util.function.Supplier<Map<String, BoxEngineStats>> statsSource,
                        String metricsToken) {
        try {
            this.http = HttpServer.create(new InetSocketAddress(port), 0);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to bind health server on port " + port, e);
        }
        http.createContext("/healthz", exchange -> respond(exchange, 200, "ok\n"));
        http.createContext("/readyz", exchange -> {
            boolean ok = ready.getAsBoolean();
            respond(exchange, ok ? 200 : 503, ok ? "ready\n" : "not ready\n");
        });
        http.createContext("/metrics", exchange -> {
            if (metricsToken != null && !bearerMatches(exchange, metricsToken)) {
                respond(exchange, 401, "metrics require Authorization: Bearer <token>\n");
                return;
            }
            respond(exchange, 200, renderMetrics(nodeId, statsSource.get()) + renderRetentionMetrics()
                    + (streamMetrics == null ? "" : renderStreamMetrics(streamMetrics.get())));
        });
        http.setExecutor(null); // default executor (a small internal pool)
    }

    static boolean bearerMatches(com.sun.net.httpserver.HttpExchange exchange, String token) {
        String header = exchange.getRequestHeaders().getFirst("Authorization");
        String presented = header != null && header.startsWith("Bearer ")
                ? header.substring("Bearer ".length()).trim() : "";
        return java.security.MessageDigest.isEqual(
                presented.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                token.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    public void start() {
        http.start();
        LOG.info("Health/metrics endpoint listening on port {}", http.getAddress().getPort());
    }

    public int port() {
        return http.getAddress().getPort();
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    /** Renders the per-Box counters in Prometheus text exposition format. */
    static String renderMetrics(int nodeId, Map<String, BoxEngineStats> byBox) {
        StringBuilder sb = new StringBuilder();
        metric(sb, "candybox_puts_total", "Total Candy puts.", nodeId, byBox, BoxEngineStats::puts);
        metric(sb, "candybox_deletes_total", "Total Candy deletes.", nodeId, byBox, BoxEngineStats::deletes);
        metric(sb, "candybox_gets_total", "Total Candy gets.", nodeId, byBox, BoxEngineStats::gets);
        metric(sb, "candybox_heads_total", "Total Candy heads.", nodeId, byBox, BoxEngineStats::heads);
        metric(sb, "candybox_lists_total", "Total Candy lists.", nodeId, byBox, BoxEngineStats::lists);
        metric(sb, "candybox_flushes_total", "Total memtable flushes.", nodeId, byBox, BoxEngineStats::flushes);
        metric(sb, "candybox_compactions_total", "Total compactions.", nodeId, byBox, BoxEngineStats::compactions);
        metric(sb, "candybox_stall_rejections_total", "Total writes rejected for L0 stall.", nodeId,
                byBox, BoxEngineStats::stallRejections);
        metric(sb, "candybox_namespace_renewals_total", "Committed namespace renewals.", nodeId, byBox, BoxEngineStats::namespaceRenewals);
        metric(sb, "candybox_namespace_rejected_claims_total", "Stale expiry claims.", nodeId, byBox, BoxEngineStats::namespaceRejectedClaims);
        metric(sb, "candybox_namespace_retirements_total", "Committed namespace retirements.", nodeId, byBox, BoxEngineStats::namespaceRetirements);
        metric(sb, "candybox_namespace_cleanup_batches_total", "Completed cleanup pages.", nodeId, byBox, BoxEngineStats::namespaceCleanupBatches);
        metric(sb, "candybox_namespace_cleanup_items_total", "Items tombstoned by cleanup.", nodeId, byBox, BoxEngineStats::namespaceCleanupItems);
        metric(sb, "candybox_namespace_failures_total", "Uncertain commits requiring recovery.", nodeId, byBox, BoxEngineStats::namespaceFailures);
        sb.append("# HELP candybox_owned_boxes Number of Boxes this node currently owns.\n");
        sb.append("# TYPE candybox_owned_boxes gauge\n");
        sb.append("candybox_owned_boxes{node=\"").append(nodeId).append("\"} ")
                .append(byBox.size()).append('\n');
        return sb.toString();
    }

    private static void metric(StringBuilder sb, String name, String help, int nodeId,
                               Map<String, BoxEngineStats> byBox,
                               java.util.function.ToLongFunction<BoxEngineStats> field) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(" counter\n");
        for (Map.Entry<String, BoxEngineStats> e : byBox.entrySet()) {
            sb.append(name).append("{node=\"").append(nodeId).append("\",box=\"")
                    .append(escape(e.getKey())).append("\"} ")
                    .append(field.applyAsLong(e.getValue())).append('\n');
        }
    }

    private static String escape(String label) {
        return label.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    @Override
    public void close() {
        http.stop(0);
    }
}
