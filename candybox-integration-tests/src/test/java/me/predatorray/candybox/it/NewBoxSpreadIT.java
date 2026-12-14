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
package me.predatorray.candybox.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import me.predatorray.candybox.bookkeeper.bk.BookKeeperLedgerStore;
import me.predatorray.candybox.client.CandyboxClient;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.common.SystemClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.zk.ZooKeeperCoordinationService;
import me.predatorray.candybox.protocol.FrameCodec;
import me.predatorray.candybox.protocol.transport.TcpTransport;
import me.predatorray.candybox.protocol.transport.TcpTransportServer;
import me.predatorray.candybox.server.CandyboxNode;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A new Box on a 3-node cluster that is already balanced by total partition count (real ZooKeeper,
 * embedded BookKeeper, TCP): the new Box's 8 partitions, all created on one node, end up owned 3/3/2
 * by all three nodes within a few balancer rounds, the existing Box does not move, and the client
 * reads and writes every partition afterwards.
 *
 * <p>Rounds are driven with {@link CandyboxNode#runBalancerOnce()} so the test can count them, and so
 * no round runs while {@code createBox} is still initializing partitions (the separate create/balance
 * race of issue 226).
 */
class NewBoxSpreadIT {

    private static EmbeddedBookKeeper bookKeeper;
    private static TestingServer zookeeper;

    @BeforeAll
    static void start() throws Exception {
        bookKeeper = new EmbeddedBookKeeper(3);
        zookeeper = new TestingServer(true);
    }

    @AfterAll
    static void stop() throws Exception {
        if (zookeeper != null) {
            zookeeper.close();
        }
        if (bookKeeper != null) {
            bookKeeper.close();
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int[] ownedPerNode(CandyboxNode observer, BoxName box, int partitions) {
        int[] owned = new int[3];
        for (int p = 0; p < partitions; p++) {
            int owner = observer.currentOwner(box, p).orElse(0);
            if (owner >= 1 && owner <= 3) {
                owned[owner - 1]++;
            }
        }
        return owned;
    }

    /** Runs balancer rounds on every node until {@code done}; returns the rounds it took. */
    private static int runRoundsUntil(List<CandyboxNode> nodes, int maxRounds,
                                      BooleanSupplier done) {
        for (int round = 1; round <= maxRounds; round++) {
            for (CandyboxNode node : nodes) {
                node.runBalancerOnce();
            }
            if (done.getAsBoolean()) {
                return round;
            }
        }
        return Integer.MAX_VALUE;
    }

    private static String keyInPartition(int partition, int count) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = "key-" + i;
            if (Partitioning.partitionOf(candidate, count) == partition) {
                return candidate;
            }
        }
        throw new AssertionError("no key found for partition " + partition);
    }

    @Test
    void newBoxSpreadsOverAllNodesOfABalancedCluster() {
        CandyboxConfig config = CandyboxConfig.builder().build(); // default 4 moves per round
        // "fresh-box" sorts before "old-box": the old balancer kept the new Box on its creator and
        // shed the old Box's partitions instead.
        BoxName existing = BoxName.of("old-box");
        BoxName fresh = BoxName.of("fresh-box");

        List<AutoCloseable> resources = new ArrayList<>();
        List<CandyboxNode> nodes = new ArrayList<>();
        try {
            for (int id = 1; id <= 3; id++) {
                int port = freePort();
                BookKeeperLedgerStore store = new BookKeeperLedgerStore(
                        bookKeeper.clientConfiguration(), bytes("candybox"));
                ZooKeeperCoordinationService coordination = new ZooKeeperCoordinationService(
                        zookeeper.getConnectString(), SystemClock.INSTANCE);
                CandyboxNode node = new CandyboxNode(id, config, store, coordination,
                        SystemClock.INSTANCE, "127.0.0.1:" + port);
                TcpTransportServer server = new TcpTransportServer(port, node.requestHandler(),
                        new FrameCodec());
                // Closed in reverse: server, node, coordination, store.
                resources.add(store);
                resources.add(coordination);
                resources.add(node);
                resources.add(server);
                nodes.add(node);
            }

            // Balance the cluster by total count first: 9 partitions, 3 per node.
            nodes.get(0).createBox(existing, 9);
            runRoundsUntil(nodes, 10,
                    () -> Arrays.equals(ownedPerNode(nodes.get(0), existing, 9), new int[] {3, 3, 3}));
            assertThat(ownedPerNode(nodes.get(0), existing, 9)).containsExactly(3, 3, 3);

            // Every node now holds exactly its total fair share. Create the new Box on node 2.
            nodes.get(1).createBox(fresh, 8);
            assertThat(ownedPerNode(nodes.get(0), fresh, 8)).containsExactly(0, 8, 0);

            // 5 moves at the default 4 per round: two rounds.
            int rounds = runRoundsUntil(nodes, 10, () -> {
                int[] owned = ownedPerNode(nodes.get(0), fresh, 8);
                Arrays.sort(owned);
                return Arrays.equals(owned, new int[] {2, 3, 3});
            });
            assertThat(rounds).isLessThanOrEqualTo(3);
            assertThat(ownedPerNode(nodes.get(0), fresh, 8)).containsExactlyInAnyOrder(3, 3, 2);
            assertThat(ownedPerNode(nodes.get(0), existing, 9)).containsExactly(3, 3, 3);

            // Stable: a few more rounds move nothing.
            int[] before = new int[8];
            for (int p = 0; p < 8; p++) {
                before[p] = nodes.get(0).currentOwner(fresh, p).orElse(-1);
            }
            runRoundsUntil(nodes, 3, () -> false);
            for (int p = 0; p < 8; p++) {
                assertThat(nodes.get(0).currentOwner(fresh, p)).contains(before[p]);
            }

            // The client routes to each partition's new owner.
            ZooKeeperCoordinationService clientCoordination = new ZooKeeperCoordinationService(
                    zookeeper.getConnectString(), SystemClock.INSTANCE);
            resources.add(clientCoordination);
            TcpTransport transport = new TcpTransport();
            resources.add(transport);
            CandyboxClient client = new CandyboxClient(transport, clientCoordination, config);
            resources.add(client);
            for (int p = 0; p < 8; p++) {
                String key = keyInPartition(p, 8);
                client.putCandy(fresh.value(), key, bytes("v" + p), "text/plain", Map.of(), null);
                assertThat(client.getCandy(fresh.value(), key)).isEqualTo(bytes("v" + p));
            }
        } finally {
            for (int i = resources.size() - 1; i >= 0; i--) {
                try {
                    resources.get(i).close();
                } catch (Exception ignored) {
                    // best-effort teardown
                }
            }
        }
    }
}
