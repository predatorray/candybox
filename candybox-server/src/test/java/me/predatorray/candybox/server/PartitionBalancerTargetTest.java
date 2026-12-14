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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import me.predatorray.candybox.server.PartitionAssignment.BoxPartition;
import org.junit.jupiter.api.Test;

/**
 * Exercises the pure {@link PartitionBalancer#computeTarget} rule by simulating rounds (each
 * round's target becomes the next round's holders): per-Box spreading, the move rate limit, the
 * fixed point of a balanced cluster, and convergence from random states.
 */
class PartitionBalancerTargetTest {

    private static List<BoxPartition> partitionsOf(Map<String, Integer> boxes) {
        List<BoxPartition> all = new ArrayList<>();
        boxes.forEach((box, count) -> {
            for (int p = 0; p < count; p++) {
                all.add(new BoxPartition(box, p));
            }
        });
        all.sort(BoxPartition::compareTo);
        return all;
    }

    private static Map<Integer, Integer> countsOf(Map<BoxPartition, Integer> owners, String box) {
        Map<Integer, Integer> counts = new TreeMap<>();
        owners.forEach((bp, node) -> {
            if (bp.box().equals(box)) {
                counts.merge(node, 1, Integer::sum);
            }
        });
        return counts;
    }

    private static int movesBetween(Map<BoxPartition, Integer> before,
                                    Map<BoxPartition, Integer> after) {
        int moves = 0;
        for (Map.Entry<BoxPartition, Integer> e : after.entrySet()) {
            Integer previous = before.get(e.getKey());
            if (previous != null && !previous.equals(e.getValue())) {
                moves++;
            }
        }
        return moves;
    }

    @Test
    void newBoxOnBalancedClusterSpreadsOverAllNodesWithinRateLimit() {
        List<Integer> members = List.of(1, 2, 3);
        // An existing Box already balanced 3/3/3 by total count. "fresh" sorts before "old".
        Map<BoxPartition, Integer> holders = new HashMap<>();
        for (int p = 0; p < 9; p++) {
            holders.put(new BoxPartition("old", p), 1 + p % 3);
        }
        // A new Box created on node 2: it owns all 8 partitions.
        for (int p = 0; p < 8; p++) {
            holders.put(new BoxPartition("fresh", p), 2);
        }
        List<BoxPartition> partitions = partitionsOf(Map.of("old", 9, "fresh", 8));

        int rounds = 0;
        while (true) {
            Map<BoxPartition, Integer> target = PartitionBalancer.computeTarget(partitions, members,
                    holders, 2).targets();
            int moves = movesBetween(holders, target);
            assertThat(moves).isLessThanOrEqualTo(2);
            if (moves == 0) {
                break;
            }
            holders = new HashMap<>(target);
            rounds++;
            assertThat(rounds).isLessThan(10);
        }
        // 5 moves at 2 per round: 3 rounds.
        assertThat(rounds).isEqualTo(3);
        assertThat(countsOf(holders, "fresh")).containsOnlyKeys(1, 2, 3);
        assertThat(countsOf(holders, "fresh").values()).allMatch(n -> n == 2 || n == 3);
        assertThat(countsOf(holders, "old").values()).containsOnly(3);
        Map<Integer, Integer> totals = new TreeMap<>();
        holders.values().forEach(n -> totals.merge(n, 1, Integer::sum));
        assertThat(totals.values()).allMatch(n -> n == 5 || n == 6);
    }

    @Test
    void clusterBalancedPerBoxAndPerNodeIsAFixedPoint() {
        List<Integer> members = List.of(1, 2, 3);
        Map<BoxPartition, Integer> holders = new HashMap<>();
        // Two Boxes of 8: remainders placed so totals are 6/5/5.
        int[] a = {1, 1, 1, 2, 2, 2, 3, 3};
        int[] b = {1, 1, 2, 2, 2, 3, 3, 3};
        for (int p = 0; p < 8; p++) {
            holders.put(new BoxPartition("a", p), a[p]);
            holders.put(new BoxPartition("b", p), b[p]);
        }
        Map<BoxPartition, Integer> target = PartitionBalancer.computeTarget(
                partitionsOf(Map.of("a", 8, "b", 8)), members, holders, 4).targets();
        assertThat(target).isEqualTo(holders);
    }

    @Test
    void convergesToPerBoxAndPerNodeFairnessFromRandomStates() {
        Random random = new Random(42);
        for (int trial = 0; trial < 5_000; trial++) {
            int memberCount = 1 + random.nextInt(8);
            List<Integer> members = new ArrayList<>();
            for (int m = 1; m <= memberCount; m++) {
                members.add(m);
            }
            Map<String, Integer> boxes = new TreeMap<>();
            int boxCount = 1 + random.nextInt(8);
            for (int i = 0; i < boxCount; i++) {
                boxes.put("box-" + i, 1 + random.nextInt(17));
            }
            List<BoxPartition> partitions = partitionsOf(boxes);
            Map<BoxPartition, Integer> holders = new HashMap<>();
            int creator = 1 + random.nextInt(memberCount);
            for (BoxPartition bp : partitions) {
                switch (random.nextInt(3)) {
                    case 0 -> holders.put(bp, creator); // created on one node
                    case 1 -> holders.put(bp, 1 + random.nextInt(memberCount));
                    default -> { } // unowned
                }
            }
            int maxMoves = 1 + random.nextInt(4);
            String scenario = "trial " + trial + " boxes " + boxes + " members " + memberCount;

            int rounds = 0;
            while (true) {
                Map<BoxPartition, Integer> target = PartitionBalancer.computeTarget(partitions,
                        members, holders, maxMoves).targets();
                int moves = movesBetween(holders, target);
                assertThat(moves).as(scenario).isLessThanOrEqualTo(maxMoves);
                if (moves == 0 && target.equals(holders)) {
                    break;
                }
                holders = new HashMap<>(target);
                assertThat(++rounds).as(scenario).isLessThan(200);
            }

            int capacity = (partitions.size() + memberCount - 1) / memberCount;
            Map<Integer, Integer> totals = new TreeMap<>();
            holders.values().forEach(n -> totals.merge(n, 1, Integer::sum));
            assertThat(totals.values()).as(scenario).allMatch(n -> n <= capacity);
            for (Map.Entry<String, Integer> box : boxes.entrySet()) {
                int boxCapacity = (box.getValue() + memberCount - 1) / memberCount;
                assertThat(countsOf(holders, box.getKey()).values()).as(scenario)
                        .allMatch(n -> n <= boxCapacity);
            }
        }
    }
}
