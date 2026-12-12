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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.util.LocalBookKeeper;

/**
 * A throwaway, single-process BookKeeper cluster for development and tests: an embedded ZooKeeper
 * server plus {@code bookies} in-process bookies, started through BookKeeper's
 * {@link LocalBookKeeper}. It backs the {@code candybox-standalone} launcher.
 *
 * <p><b>Not for production.</b> All state lives in fresh directories under {@code java.io.tmpdir}
 * and is deleted by {@link #close()} (a killed process leaves them behind); nothing survives a
 * restart. ZooKeeper and the bookies listen on all interfaces without authentication. Bookie journals are not fsynced
 * ({@code journalSyncData=false}), so a host crash can lose acknowledged writes. Running the
 * embedded ZooKeeper server needs Dropwizard {@code metrics-core} and {@code snappy-java} on the
 * classpath, which BookKeeper does not pull in transitively.
 */
public final class LocalBookKeeperCluster implements AutoCloseable {

    /** ZooKeeper's allow-list of four-letter-word commands (it only allows {@code srvr} by default). */
    static final String FOUR_LETTER_WORDS = "zookeeper.4lw.commands.whitelist";

    private final int zkPort;
    private final int bookies;
    private final LocalBookKeeper local;
    private final AtomicBoolean closed = new AtomicBoolean();

    private LocalBookKeeperCluster(int zkPort, int bookies, LocalBookKeeper local) {
        this.zkPort = zkPort;
        this.bookies = bookies;
        this.local = local;
    }

    /**
     * Starts ZooKeeper on {@code zkPort} and {@code bookies} bookies on free ports, then waits until
     * a ledger with an ensemble of every bookie can be created.
     *
     * @throws IllegalStateException if the cluster cannot start or is not ready within {@code timeout}
     */
    public static LocalBookKeeperCluster start(int zkPort, int bookies, Duration timeout) {
        if (zkPort < 1 || zkPort > 65535) {
            throw new IllegalArgumentException("zkPort must be 1..65535, got " + zkPort);
        }
        if (bookies < 1) {
            throw new IllegalArgumentException("bookies must be >= 1, got " + bookies);
        }
        allowStatCommand();
        ServerConfiguration conf = new ServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri(zkPort));
        conf.setAllowLoopback(true);
        // Throwaway data: skip the journal fsync so writes are fast on laptops and CI runners.
        conf.setJournalSyncData(false);
        // Do not turn the only bookie read-only just because a developer's disk is 95% full.
        conf.setDiskUsageWarnThreshold(0.98f);
        conf.setDiskUsageThreshold(0.99f);
        LocalBookKeeper local;
        try {
            local = LocalBookKeeper.getLocalBookies("127.0.0.1", zkPort, bookies, true, conf);
            local.start();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to start the local BookKeeper cluster", e);
        }
        LocalBookKeeperCluster cluster = new LocalBookKeeperCluster(zkPort, bookies, local);
        try {
            cluster.awaitReady(timeout);
        } catch (RuntimeException e) {
            cluster.close();
            throw e;
        }
        return cluster;
    }

    /**
     * {@link LocalBookKeeper} waits for its ZooKeeper server by polling the {@code stat} command,
     * which ZooKeeper 3.5+ refuses unless allow-listed, so without this every start silently waits
     * out a 30 s timeout. Adds {@code stat} to the JVM-wide allow-list, keeping any configured entries.
     * The system property is process-wide: it applies to every ZooKeeper server started in this JVM
     * afterwards, and is not restored by {@link #close()}. Public so that other in-JVM clusters
     * built on {@link LocalBookKeeper}, such as the integration tests' embedded cluster, can reuse it.
     */
    public static void allowStatCommand() {
        String current = System.getProperty(FOUR_LETTER_WORDS);
        if (current == null || current.isBlank()) {
            System.setProperty(FOUR_LETTER_WORDS, "srvr,stat");
            return;
        }
        for (String command : current.split(",")) {
            String c = command.trim();
            if (c.equals("*") || c.equals("stat")) {
                return;
            }
        }
        System.setProperty(FOUR_LETTER_WORDS, current + ",stat");
    }

    /** The embedded ZooKeeper's {@code host:port} connect string. */
    public String zookeeperConnect() {
        return "127.0.0.1:" + zkPort;
    }

    /** The {@code zk://…/ledgers} metadata service URI the bookies registered under. */
    public String metadataServiceUri() {
        return metadataServiceUri(zkPort);
    }

    public int bookies() {
        return bookies;
    }

    private static String metadataServiceUri(int zkPort) {
        return "zk://127.0.0.1:" + zkPort + "/ledgers";
    }

    private void awaitReady(Duration timeout) {
        ClientConfiguration clientConf = new ClientConfiguration();
        clientConf.setMetadataServiceUri(metadataServiceUri());
        long deadline = System.nanoTime() + timeout.toNanos();
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try (BookKeeper bk = new BookKeeper(clientConf)) {
                long id = bk.createLedger(bookies, bookies, bookies, BookKeeper.DigestType.CRC32C,
                        "probe".getBytes(StandardCharsets.UTF_8)).getId();
                bk.deleteLedger(id);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for BookKeeper", e);
            } catch (Exception e) {
                last = e;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for BookKeeper", e);
            }
        }
        throw new IllegalStateException("Local BookKeeper cluster was not ready within " + timeout, last);
    }

    /** Stops the bookies and ZooKeeper and deletes their directories. Idempotent, best-effort. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            local.close();
        } catch (Exception e) {
            // best-effort teardown of a throwaway cluster
        }
    }
}
