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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.BoxDescriptor;
import me.predatorray.candybox.coordination.CandyboxKeys;
import me.predatorray.candybox.coordination.CasConflictException;
import me.predatorray.candybox.coordination.CoordinationService;
import me.predatorray.candybox.coordination.Lease;
import me.predatorray.candybox.coordination.LeaseInfo;
import me.predatorray.candybox.coordination.VersionedValue;
import me.predatorray.candybox.server.PartitionAssignment.BoxPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Spreads partition ownership evenly across the cluster. Every node runs a balancing round on a
 * timer; whichever node holds the {@code cluster/balancer} lease acts as the <b>elected
 * coordinator</b> and publishes the desired assignment table, and <b>every</b> node (coordinator or
 * not) then converges on it: releasing partitions assigned elsewhere (with a pre-handover flush) and
 * acquiring partitions assigned to it once their lease is free.
 *
 * <p>The target computation is sticky and rate-limited:
 * <ul>
 *   <li>a live owner keeps its partitions of each Box up to its quota of that Box, and the quotas
 *       keep every member within ⌈partitions/members⌉ in total <em>and</em>
 *       ⌈boxPartitions/members⌉ of each Box — no gratuitous shuffling, yet a new Box, which
 *       {@link CandyboxNode#createBox} leaves wholly on the creating node, still spreads over the
 *       live members of a cluster that was already balanced by total count;</li>
 *   <li>unowned partitions (a dead node's partitions, or a Box whose creator died) are failover
 *       and are assigned to the members furthest below their quota without limit;</li>
 *   <li>at most {@link CandyboxConfig#balancerMaxMovesPerRound()} partitions are taken away from a
 *       <em>live</em> owner per round, so a node join migrates load gradually.</li>
 * </ul>
 *
 * <p>The table is advisory; safety always rests on the per-partition fenced lease. A move converges
 * over polling rounds: the old owner releases in one round, the new owner acquires once it observes
 * the lease free.
 */
final class PartitionBalancer {

    private static final Logger LOG = LoggerFactory.getLogger(PartitionBalancer.class);

    private final CandyboxNode node;
    private final CoordinationService coordination;
    private final CandyboxConfig config;

    PartitionBalancer(CandyboxNode node, CoordinationService coordination, CandyboxConfig config) {
        this.node = node;
        this.coordination = coordination;
        this.config = config;
    }

    /** One balancing round: coordinate (if elected) then converge on the published assignment. */
    void runOnce() {
        try {
            node.rotateAllocationEpochs();
            node.sweepDeletedBoxes();
        } catch (RuntimeException e) {
            LOG.warn("Deleted-box sweep failed on node {}", node.nodeId(), e);
        }
        try {
            coordinateIfElected();
        } catch (RuntimeException e) {
            LOG.warn("Balancer coordination round failed on node {}", node.nodeId(), e);
        }
        try {
            applyAssignment();
        } catch (RuntimeException e) {
            LOG.warn("Balancer apply round failed on node {}", node.nodeId(), e);
        }
    }

    // ---- coordinator side --------------------------------------------------------------------

    private void coordinateIfElected() {
        Optional<Lease> lease = coordination.tryAcquireLease(CandyboxKeys.BALANCER_RESOURCE,
                node.nodeId(), config.ownershipLeaseTtlMillis());
        if (lease.isEmpty()) {
            return; // another node coordinates
        }
        node.reconcileAllocations();
        List<Integer> members = coordination.members();
        List<BoxPartition> partitions = allPartitions();
        if (members.isEmpty() || partitions.isEmpty()) {
            return;
        }
        PartitionAssignment current = readAssignment().map(v -> PartitionAssignment.decode(v.value()))
                .orElse(PartitionAssignment.empty());
        PartitionAssignment target = computeTarget(partitions, members);
        if (!target.targets().equals(current.targets())) {
            publish(target);
        }
    }

    /** Every partition of every existing Box (descriptor present), in deterministic order. */
    private List<BoxPartition> allPartitions() {
        List<BoxPartition> all = new ArrayList<>();
        for (String boxName : coordination.children(CandyboxKeys.BOXES_ROOT)) {
            // A deleted Box can leave lease znodes behind; only the descriptor makes it real.
            Optional<VersionedValue> meta = coordination.get(CandyboxKeys.boxMetaKey(boxName));
            if (meta.isEmpty()) {
                continue;
            }
            int count = BoxDescriptor.decode(meta.get().value()).partitionCount();
            for (int p = 0; p < count; p++) {
                all.add(new BoxPartition(boxName, p));
            }
        }
        all.sort(BoxPartition::compareTo);
        return all;
    }

    private PartitionAssignment computeTarget(List<BoxPartition> partitions, List<Integer> members) {
        Map<BoxPartition, Integer> holders = new HashMap<>();
        for (BoxPartition bp : partitions) {
            Integer holder = liveHolder(bp);
            if (holder != null) {
                holders.put(bp, holder);
            }
        }
        return computeTarget(partitions, members, holders, config.balancerMaxMovesPerRound());
    }

    /**
     * The pure target computation. Fairness has two levels:
     * <ul>
     *   <li><b>per node</b>: at most ⌈partitions/members⌉ partitions in total;</li>
     *   <li><b>per Box</b>: at most ⌈boxPartitions/members⌉ partitions of each Box, so a new Box
     *       created on a cluster that is already balanced by total count still spreads.</li>
     * </ul>
     * Both hold at once through per-member <em>quotas</em> ({@link #quotas}): every member gets
     * ⌊boxPartitions/members⌋ of each Box, and the remainder partitions of each Box go to distinct
     * members, at most ⌈remainders/members⌉ per member. A live owner keeps its partitions of a Box
     * up to its quota; the rest are filled into members below their quota. A cluster within both
     * bounds is a fixed point (the quotas then match what each member holds), so nothing moves
     * once balanced, and every move away from a live holder counts against {@code maxMoves}.
     *
     * @param holders the live lease holder of each owned partition (absent: unowned)
     */
    static PartitionAssignment computeTarget(List<BoxPartition> partitions, List<Integer> members,
                                             Map<BoxPartition, Integer> holders, int maxMoves) {
        Set<Integer> memberSet = new TreeSet<>(members);
        Map<String, Integer> boxSizes = new TreeMap<>();
        Map<String, Map<Integer, Integer>> held = new HashMap<>();
        for (BoxPartition bp : partitions) {
            boxSizes.merge(bp.box(), 1, Integer::sum);
            Integer holder = holders.get(bp);
            if (holder != null && memberSet.contains(holder)) {
                held.computeIfAbsent(bp.box(), b -> new HashMap<>()).merge(holder, 1, Integer::sum);
            }
        }
        Map<String, Map<Integer, Integer>> quota = quotas(boxSizes, List.copyOf(memberSet), held);

        Map<Integer, Integer> load = new TreeMap<>();
        for (int member : memberSet) {
            load.put(member, 0);
        }
        Map<String, Map<Integer, Integer>> boxLoad = new HashMap<>();

        Map<BoxPartition, Integer> targets = new LinkedHashMap<>();
        List<BoxPartition> unowned = new ArrayList<>();
        Map<BoxPartition, Integer> overflow = new LinkedHashMap<>(); // candidate moves: bp -> holder

        for (BoxPartition bp : partitions) {
            Integer holder = holders.get(bp);
            if (holder == null) {
                unowned.add(bp); // failover: not a "move", never rate-limited
            } else if (!memberSet.contains(holder)) {
                // Holder lost its membership session but its lease is valid: leave the partition
                // until the lease lapses, so a ZooKeeper blip does not hand over a live node.
                targets.put(bp, holder);
            } else if (count(boxLoad, bp.box(), holder) < count(quota, bp.box(), holder)) {
                assign(targets, load, boxLoad, bp, holder); // sticky: within the owner's quota
            } else {
                overflow.put(bp, holder); // live owner above its quota: moving this away counts
            }
        }

        for (BoxPartition bp : unowned) {
            assign(targets, load, boxLoad, bp, bestMember(bp.box(), load, boxLoad, quota));
        }

        int movesLeft = maxMoves;
        for (Map.Entry<BoxPartition, Integer> e : overflow.entrySet()) {
            BoxPartition bp = e.getKey();
            int member = e.getValue(); // rate limit reached: the live owner keeps it this round
            if (movesLeft > 0) {
                int best = bestMember(bp.box(), load, boxLoad, quota);
                if (count(boxLoad, bp.box(), best) < count(quota, bp.box(), best)) {
                    member = best;
                    movesLeft--;
                }
            }
            assign(targets, load, boxLoad, bp, member);
        }
        return new PartitionAssignment(targets);
    }

    /**
     * Each member's quota of each Box: ⌊size/members⌋, plus one for the members that take one of
     * the Box's {@code size mod members} remainder partitions. A member takes at most one remainder
     * of a Box and at most ⌈remainders/members⌉ in total, which keeps its total quota within
     * ⌈partitions/members⌉. Remainders go first to members that already hold more than
     * ⌊size/members⌋ of the Box (so a balanced cluster keeps its layout), and an augmenting-path
     * pass completes the assignment, which always exists: dealing the remainders out round-robin
     * across Boxes is one.
     */
    static Map<String, Map<Integer, Integer>> quotas(Map<String, Integer> boxSizes,
                                                     List<Integer> members,
                                                     Map<String, Map<Integer, Integer>> held) {
        int memberCount = members.size();
        List<String> boxes = new ArrayList<>();
        int remainders = 0;
        for (Map.Entry<String, Integer> e : boxSizes.entrySet()) {
            if (e.getValue() % memberCount != 0) {
                boxes.add(e.getKey());
                remainders += e.getValue() % memberCount;
            }
        }
        int perMember = (remainders + memberCount - 1) / memberCount;
        boolean[][] extra = new boolean[boxes.size()][memberCount];
        int[] missing = new int[boxes.size()];
        int[] used = new int[memberCount];

        // Greedy: members already holding above the base keep their remainder, most-held first.
        for (int b = 0; b < boxes.size(); b++) {
            String box = boxes.get(b);
            int base = boxSizes.get(box) / memberCount;
            missing[b] = boxSizes.get(box) % memberCount;
            Map<Integer, Integer> heldOfBox = held.getOrDefault(box, Map.of());
            List<Integer> order = new ArrayList<>();
            for (int m = 0; m < memberCount; m++) {
                if (heldOfBox.getOrDefault(members.get(m), 0) > base) {
                    order.add(m);
                }
            }
            order.sort(Comparator.comparingInt(
                    (Integer m) -> -heldOfBox.getOrDefault(members.get(m), 0)));
            for (int m : order) {
                if (missing[b] > 0 && used[m] < perMember) {
                    extra[b][m] = true;
                    used[m]++;
                    missing[b]--;
                }
            }
        }
        // Fill: spare capacity first (fewest remainders so far), then augmenting paths.
        for (int b = 0; b < boxes.size(); b++) {
            while (missing[b] > 0) {
                int pick = -1;
                for (int m = 0; m < memberCount; m++) {
                    if (!extra[b][m] && used[m] < perMember && (pick < 0 || used[m] < used[pick])) {
                        pick = m;
                    }
                }
                if (pick >= 0) {
                    extra[b][pick] = true;
                    used[pick]++;
                } else if (!augment(b, extra, used, perMember)) {
                    throw new IllegalStateException("no remainder assignment for " + boxes.get(b));
                }
                missing[b]--;
            }
        }

        Map<String, Map<Integer, Integer>> quota = new HashMap<>();
        Map<String, Integer> boxIndex = new HashMap<>();
        for (int b = 0; b < boxes.size(); b++) {
            boxIndex.put(boxes.get(b), b);
        }
        for (Map.Entry<String, Integer> e : boxSizes.entrySet()) {
            Map<Integer, Integer> ofBox = new HashMap<>();
            Integer b = boxIndex.get(e.getKey());
            for (int m = 0; m < memberCount; m++) {
                int q = e.getValue() / memberCount + (b != null && extra[b][m] ? 1 : 0);
                ofBox.put(members.get(m), q);
            }
            quota.put(e.getKey(), ofBox);
        }
        return quota;
    }

    /**
     * Gives Box {@code start} one more remainder through an augmenting path: Box → member it lacks
     * → (if that member is full) another Box of that member gives its remainder up → … → a member
     * with spare capacity. Every Box on the path keeps its remainder count.
     */
    private static boolean augment(int start, boolean[][] extra, int[] used, int perMember) {
        int boxCount = extra.length;
        int memberCount = used.length;
        int[] boxVia = new int[boxCount]; // the member through which a box was reached
        int[] memberVia = new int[memberCount]; // the box from which a member was reached
        Arrays.fill(boxVia, -2);
        Arrays.fill(memberVia, -1);
        boxVia[start] = -1;
        ArrayDeque<Integer> queue = new ArrayDeque<>();
        queue.add(start);
        while (!queue.isEmpty()) {
            int b = queue.poll();
            for (int m = 0; m < memberCount; m++) {
                if (extra[b][m] || memberVia[m] >= 0) {
                    continue;
                }
                memberVia[m] = b;
                if (used[m] < perMember) {
                    // Apply the path backwards: each box takes the member, the previous holder box
                    // releases the member it was reached through.
                    int member = m;
                    used[member]++;
                    while (true) {
                        int box = memberVia[member];
                        extra[box][member] = true;
                        int previous = boxVia[box];
                        if (previous < 0) {
                            return true;
                        }
                        extra[box][previous] = false;
                        member = previous;
                    }
                }
                for (int other = 0; other < boxCount; other++) {
                    if (extra[other][m] && boxVia[other] == -2) {
                        boxVia[other] = m;
                        queue.add(other);
                    }
                }
            }
        }
        return false;
    }

    private Integer liveHolder(BoxPartition bp) {
        return coordination.leaseHolder(CandyboxKeys.ownerResource(bp.box(), bp.partition()))
                .map(LeaseInfo::ownerNodeId)
                .orElse(null);
    }

    private static int count(Map<String, Map<Integer, Integer>> counts, String box, int member) {
        return counts.getOrDefault(box, Map.of()).getOrDefault(member, 0);
    }

    private static void assign(Map<BoxPartition, Integer> targets, Map<Integer, Integer> load,
                               Map<String, Map<Integer, Integer>> boxLoad, BoxPartition bp,
                               int member) {
        targets.put(bp, member);
        load.merge(member, 1, Integer::sum);
        boxLoad.computeIfAbsent(bp.box(), b -> new HashMap<>()).merge(member, 1, Integer::sum);
    }

    /**
     * Where one more partition of {@code box} goes: the member furthest below its quota of the
     * Box, then the least loaded overall, then the lowest node id.
     */
    private static int bestMember(String box, Map<Integer, Integer> load,
                                  Map<String, Map<Integer, Integer>> boxLoad,
                                  Map<String, Map<Integer, Integer>> quota) {
        int best = -1;
        int bestDeficit = Integer.MIN_VALUE;
        int bestLoad = Integer.MAX_VALUE;
        for (Map.Entry<Integer, Integer> e : load.entrySet()) {
            int member = e.getKey();
            int deficit = count(quota, box, member) - count(boxLoad, box, member);
            if (deficit > bestDeficit || (deficit == bestDeficit && e.getValue() < bestLoad)) {
                best = member;
                bestDeficit = deficit;
                bestLoad = e.getValue();
            }
        }
        return best;
    }

    private Optional<VersionedValue> readAssignment() {
        return coordination.get(CandyboxKeys.ASSIGNMENT_KEY);
    }

    private void publish(PartitionAssignment assignment) {
        try {
            Optional<VersionedValue> current = readAssignment();
            if (current.isEmpty()) {
                coordination.create(CandyboxKeys.ASSIGNMENT_KEY, assignment.encode());
            } else {
                coordination.compareAndSet(CandyboxKeys.ASSIGNMENT_KEY, assignment.encode(),
                        current.get().version());
            }
        } catch (CasConflictException raced) {
            LOG.debug("Assignment publish lost a race; will retry next round");
        }
    }

    // ---- every-node side ---------------------------------------------------------------------

    private void applyAssignment() {
        Optional<VersionedValue> stored = readAssignment();
        if (stored.isEmpty()) {
            return;
        }
        PartitionAssignment assignment = PartitionAssignment.decode(stored.get().value());
        List<Integer> members = coordination.members();

        // Release first, so our partitions free up for their new owners within this round.
        for (Map.Entry<BoxPartition, Integer> e : assignment.targets().entrySet()) {
            BoxPartition bp = e.getKey();
            int target = e.getValue();
            if (target != node.nodeId() && node.ownsPartition(bp.box(), bp.partition())
                    && members.contains(target)) {
                LOG.info("Node {} handing over box {} partition {} to node {}", node.nodeId(),
                        bp.box(), bp.partition(), target);
                node.releasePartitionForHandover(BoxName.of(bp.box()), bp.partition());
            }
        }
        for (Map.Entry<BoxPartition, Integer> e : assignment.targets().entrySet()) {
            BoxPartition bp = e.getKey();
            if (e.getValue() != node.nodeId() || node.ownsPartition(bp.box(), bp.partition())) {
                continue;
            }
            if (coordination.leaseHolder(CandyboxKeys.ownerResource(bp.box(), bp.partition()))
                    .isPresent()) {
                continue; // previous owner has not released/expired yet; retry next round
            }
            try {
                node.openPartition(BoxName.of(bp.box()), bp.partition());
            } catch (RuntimeException ex) {
                // Lost an acquire race, or the Box vanished concurrently; converge next round.
                LOG.info("Node {} could not take box {} partition {} yet: {}", node.nodeId(),
                        bp.box(), bp.partition(), ex.getMessage());
            }
        }
    }
}
